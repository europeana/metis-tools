package eu.europeana.metis.migration.counter.domain.service;

import eu.europeana.metis.core.common.DaoFieldNames;
import eu.europeana.metis.core.dao.WorkflowExecutionDao.ResultList;
import eu.europeana.metis.core.engine.base.EngineTask;
import eu.europeana.metis.core.engine.base.EngineTaskClient;
import eu.europeana.metis.core.engine.base.EngineTaskSettings;
import eu.europeana.metis.core.engine.base.task.report.EngineTaskProgress;
import eu.europeana.metis.core.workflow.WorkflowExecution;
import eu.europeana.metis.core.workflow.WorkflowStatus;
import eu.europeana.metis.core.workflow.plugins.AbstractExecutablePlugin;
import eu.europeana.metis.core.workflow.plugins.AbstractMetisPlugin;
import eu.europeana.metis.core.workflow.plugins.ExecutionProgress;
import eu.europeana.metis.core.workflow.plugins.PluginStatus;
import eu.europeana.metis.core.workflow.plugins.PluginType;
import eu.europeana.metis.exception.ExternalTaskException;
import eu.europeana.metis.migration.counter.dao.MetisCoreMongoDao;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import lombok.extern.slf4j.Slf4j;
import org.bson.types.ObjectId;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * The type Migration service.
 *
 * @param <S> the type parameter
 * @param <T> the type parameter
 */
@Slf4j
@Service
public class MigrationService<S extends EngineTaskSettings, T extends EngineTask> {

  private final EngineTaskClient<S, T> engineTaskClient;

  private final MetisCoreMongoDao metisCoreMongoDao;

  @Value("${mode}")
  private String mode;

  /**
   * Instantiates a new Migration service.
   *
   * @param metisCoreMongoDao the Metis core mongo dao
   * @param engineTaskClient the engine task client
   */
  public MigrationService(MetisCoreMongoDao metisCoreMongoDao, EngineTaskClient<S, T> engineTaskClient) {
    this.metisCoreMongoDao = metisCoreMongoDao;
    this.engineTaskClient = engineTaskClient;
  }

  /**
   * Preview list.
   *
   * @param datasetId the dataset id
   * @return the list
   */
  public List<WorkflowExecutionExecutionProgress> preview(String datasetId) throws IOException {
    log.info("Starting migration process...{}", datasetId);
    List<WorkflowExecutionExecutionProgress> results = new ArrayList<>();
    final ResultList<WorkflowExecution> allExecutions = metisCoreMongoDao.getWorkflowExecutionDao()
                                                                         .getAllWorkflowExecutions(Set.of(datasetId), null,
                                                                             DaoFieldNames.STARTED_DATE, false, 0,
                                                                             null, false);
    final long total = allExecutions.results().size();
    AtomicLong processed = new AtomicLong(0);
    allExecutions.results()
                 .forEach(workflowExecution -> {
                   long current = processed.incrementAndGet();
                   double percentage = (current * 100.0) / total;
                   log.info("» datasetId:{} progress: {}% {}/{}", datasetId, String.format("%.2f", percentage), current, total);
                   workflowExecution.getMetisPlugins()
                                    .stream()
                                    .filter( metisPlugin -> !PluginType.DEPUBLISH.equals(metisPlugin.getPluginType())
                                        && (PluginStatus.FINISHED.equals(metisPlugin.getPluginStatus())
                                            || PluginStatus.CANCELLED.equals(metisPlugin.getPluginStatus())
                                             || PluginStatus.FAILED.equals(metisPlugin.getPluginStatus()))
                                    )
                                    .forEach(metisPlugin -> {
                                      if (metisPlugin instanceof AbstractExecutablePlugin<?>) {
                                        log.info("Executing metisPlugin {}.", metisPlugin.getClass().getSimpleName());
                                        ExecutionProgress executionProgressTemp = ((AbstractExecutablePlugin<?>) metisPlugin).getExecutionProgress();
                                        ExecutionProgress executionProgress = new ExecutionProgress(executionProgressTemp);
                                        try {
                                          String taskId = ((AbstractExecutablePlugin<?>) metisPlugin).getExternalTaskId();
                                          if (taskId != null) {
                                            log.info("Requesting progress information for externalTaskId: {}",
                                                taskId);
                                            EngineTaskProgress engineTaskProgress = engineTaskClient.getEngineTaskProgress(
                                                ((AbstractExecutablePlugin<?>) metisPlugin).getTopologyName(),
                                                taskId,
                                                (((AbstractExecutablePlugin<?>) metisPlugin).getPluginMetadata()).getExecutablePluginType());
                                            // update cases
                                            ExecutionProgress updateExecutionProgress = updateCaseNo1(engineTaskProgress,
                                                executionProgress, metisPlugin);
                                            if (updateExecutionProgress != null) {
                                              log.warn("® updateCaseNo1 {}", metisPlugin.getId());
                                              results.add(new WorkflowExecutionExecutionProgress(workflowExecution, metisPlugin,
                                                  updateExecutionProgress));
                                            }
                                            /*ExecutionProgress updateExecutionProgress = updateCaseNo4(executionProgress, engineTaskProgress, metisPlugin);
                                            if (updateExecutionProgress != null) {
                                              log.warn("® updateCaseNo4 {}", metisPlugin.getId());
                                              results.add(new WorkflowExecutionExecutionProgress(workflowExecution, metisPlugin,
                                                  updateExecutionProgress));
                                            }*/
                                            /*updateCaseNo2(executionProgress, engineTaskProgress);
                                            updateCaseNo3(executionProgress, engineTaskProgress);
                                            updateCaseNo4(executionProgress, engineTaskProgress);
                                            updateCaseNo5(metisPlugin, executionProgress, engineTaskProgress);
                                            updateCaseNo6(metisPlugin, engineTaskProgress, executionProgress);
                                            updateCaseNo7(engineTaskProgress, executionProgress);*/
                                            if (!isProgressEqual(executionProgress, engineTaskProgress)/*
                                                && !hasExclusionDifference(executionProgress, engineTaskProgress))
                                                || hasWrongFinishCounters(metisPlugin, engineTaskProgress, executionProgress)*/) {
                                              log.info("Metis & eCloud different");
                                              logExecutionProgressWithHeader(executionProgress, metisPlugin, "#");
                                              logEngineTaskProgress(engineTaskProgress, metisPlugin, "#");

                                            }
                                          }
                                        } catch (ExternalTaskException e) {
                                          log.error("exception while fetching engineTaskClient", e);
                                        }
                                      }
                                    });
                 });
    log.info("Ending preview process dataset id: {}", datasetId);
    return List.copyOf(results);
  }

  private static void updateCaseNo7(EngineTaskProgress engineTaskProgress, ExecutionProgress executionProgress) {
    // if is a valid ecloud record we adopt it on metis fully
    //    if (isValidExpectedRecords(engineTaskProgress.getProcessedRecords(), engineTaskProgress.getExpectedRecords())
    //    && isValidProcessedRecords(engineTaskProgress.getProcessedRecords(),
    //        engineTaskProgress.getSuccessRecords(),
    //        engineTaskProgress.getFailRecords(),
    //        engineTaskProgress.getUnchangedRecords(),
    //        engineTaskProgress.getDuplicateRecords())
    //    && isValidSuccessRecords(engineTaskProgress.getSuccessRecords())
    //    && isValidFailedRecords(engineTaskProgress.getFailRecords())
    //    && isValidDuplicateRecords(engineTaskProgress.getDuplicateRecords())
    //    && isValidExpectedRecords(engineTaskProgress.getProcessedDepublishRecords(), engineTaskProgress.getExpectedDepublishRecords())
    //    && isValidProcessedDepublishRecords(engineTaskProgress.getProcessedDepublishRecords(),
    //        engineTaskProgress.getSuccessDepublishRecords(),
    //        engineTaskProgress.getFailDepublishRecords())
    //    ) {
    //      copyRecordFromEcloudToMetis(engineTaskProgress, executionProgress);
    //    }
  }

  private static void copyRecordFromEcloudToMetis(EngineTaskProgress engineTaskProgress, ExecutionProgress executionProgress) {
    executionProgress.setExpectedRecords(engineTaskProgress.getExpectedRecords());
    executionProgress.setProcessedRecords(engineTaskProgress.getProcessedRecords());
    executionProgress.setSuccessRecords(engineTaskProgress.getSuccessRecords());
    executionProgress.setFailRecords(engineTaskProgress.getFailRecords());
    executionProgress.setWarningRecords(engineTaskProgress.getWarningRecords());
    executionProgress.setDuplicateRecords(engineTaskProgress.getDuplicateRecords());
    executionProgress.setUnchangedRecords(engineTaskProgress.getUnchangedRecords());
    executionProgress.setExpectedDepublishRecords(engineTaskProgress.getExpectedDepublishRecords());
    executionProgress.setSuccessDepublishRecords(engineTaskProgress.getSuccessDepublishRecords());
    executionProgress.setFailDepublishRecords(engineTaskProgress.getFailDepublishRecords());
    executionProgress.setProcessedDepublishRecords(engineTaskProgress.getProcessedDepublishRecords());
  }

  private static boolean hasWrongFinishCounters(AbstractMetisPlugin<?> metisPlugin, EngineTaskProgress engineTaskProgress,
      ExecutionProgress executionProgress) {
    // cases where the plugin is Finish checks for ecloud or for metis that the counters match
    return PluginStatus.FINISHED.equals(metisPlugin.getPluginStatus())
        // Ecloud
        && (((engineTaskProgress.getExpectedRecords() != engineTaskProgress.getProcessedRecords()
        && engineTaskProgress.getExpectedDepublishRecords() != engineTaskProgress.getProcessedDepublishRecords()
        && engineTaskProgress.getProcessedDepublishRecords() != (engineTaskProgress.getSuccessDepublishRecords()
        + engineTaskProgress.getFailDepublishRecords()))
        || (engineTaskProgress.getExpectedDepublishRecords() != engineTaskProgress.getProcessedDepublishRecords()
        && engineTaskProgress.getProcessedDepublishRecords() != (engineTaskProgress.getSuccessDepublishRecords()
        + engineTaskProgress.getFailDepublishRecords())))
        // Metis
        || ((executionProgress.getExpectedRecords() != executionProgress.getProcessedRecords()
        && executionProgress.getExpectedDepublishRecords() != executionProgress.getProcessedDepublishRecords()
        && executionProgress.getProcessedDepublishRecords() != (executionProgress.getSuccessDepublishRecords()
        + executionProgress.getFailDepublishRecords()))
        || (executionProgress.getExpectedDepublishRecords() != executionProgress.getProcessedDepublishRecords()
        && executionProgress.getProcessedDepublishRecords() != (executionProgress.getSuccessDepublishRecords()
        + executionProgress.getFailDepublishRecords()))));
  }

  private static void updateCaseNo6(AbstractMetisPlugin<?> metisPlugin, EngineTaskProgress engineTaskProgress,
      ExecutionProgress executionProgress) {
    // if CANCELLED(PluginStatus.Category.TERMINAL),
    //    FAILED(PluginStatus.Category.TERMINAL);
    // copy values from ecloud. apply the valid formula to the values of ecloud.
    // warning and duplicates should be zeros.
    // copy all values from ecloud to metis.
    // if they are correct we overwrite it.
    if (PluginStatus.CANCELLED.equals(metisPlugin.getPluginStatus()) ||
        PluginStatus.FAILED.equals(metisPlugin.getPluginStatus())) {
      if (isValidExpectedRecords(engineTaskProgress.getProcessedRecords(), engineTaskProgress.getExpectedRecords(),
          metisPlugin.getPluginStatus())
          && isValidProcessedRecords(engineTaskProgress.getProcessedRecords(),
          engineTaskProgress.getSuccessRecords(),
          engineTaskProgress.getFailRecords(),
          engineTaskProgress.getUnchangedRecords(),
          engineTaskProgress.getDuplicateRecords())
          && isValidProcessedDepublishRecords(engineTaskProgress.getProcessedDepublishRecords(),
          engineTaskProgress.getSuccessDepublishRecords(),
          engineTaskProgress.getFailDepublishRecords())) {
        copyRecordFromEcloudToMetis(engineTaskProgress, executionProgress);
      }

    }
  }

  private static void updateCaseNo5(AbstractMetisPlugin<?> metisPlugin, ExecutionProgress executionProgress,
      EngineTaskProgress engineTaskProgress) {
    // if is depublish
    // if values are expected, process, and success, and copy ecloud counters to
    // expecteddepub, successdepub, processeddepub
    // make it zero and failedDepublish and failedrecords is zero for this case.
    if (PluginType.DEPUBLISH.equals(metisPlugin.getPluginType())) {
      if (executionProgress.getExpectedRecords() == engineTaskProgress.getExpectedRecords()) {
        engineTaskProgress.setExpectedDepublishRecords(engineTaskProgress.getExpectedRecords());
        executionProgress.setExpectedDepublishRecords(engineTaskProgress.getExpectedRecords());
        engineTaskProgress.setExpectedRecords(0);
        executionProgress.setExpectedRecords(0);
      }

      if (executionProgress.getProcessedRecords() == engineTaskProgress.getProcessedRecords()) {
        engineTaskProgress.setProcessedDepublishRecords(engineTaskProgress.getProcessedRecords());
        executionProgress.setProcessedDepublishRecords(engineTaskProgress.getProcessedRecords());
        engineTaskProgress.setProcessedRecords(0);
        executionProgress.setProcessedRecords(0);
      }

      if (executionProgress.getSuccessRecords() == engineTaskProgress.getSuccessRecords()) {
        engineTaskProgress.setSuccessDepublishRecords(engineTaskProgress.getSuccessRecords());
        executionProgress.setSuccessDepublishRecords(engineTaskProgress.getSuccessRecords());
        engineTaskProgress.setSuccessRecords(0);
        executionProgress.setSuccessRecords(0);
      }

      if (executionProgress.getFailRecords() == engineTaskProgress.getFailRecords()) {
        engineTaskProgress.setFailDepublishRecords(engineTaskProgress.getFailRecords());
        executionProgress.setFailDepublishRecords(engineTaskProgress.getFailRecords());
        engineTaskProgress.setFailRecords(0);
        executionProgress.setFailRecords(0);
      }
    }
  }

  private static boolean hasExclusionDifference(ExecutionProgress executionProgress, EngineTaskProgress engineTaskProgress) {
    //  a) metis has bigger expected records vs. ecloud.
    //  b) metis has bigger processed records vs. ecloud. failed bigger than ecloud.
    return executionProgress.getExpectedRecords() > engineTaskProgress.getExpectedRecords()
        || executionProgress.getProcessedRecords() > engineTaskProgress.getProcessedRecords();

  }

  private static ExecutionProgress updateCaseNo4(ExecutionProgress executionProgress, EngineTaskProgress engineTaskProgress, AbstractMetisPlugin<?> plugin) {
    // update if metis expected is lower or equal than ecloud expected and it is valid
    // and the rest are zeroes
    if (isPositiveValue(executionProgress.getExpectedRecords())
        && isPositiveValue(engineTaskProgress.getExpectedRecords())
        && executionProgress.getExpectedRecords() <= engineTaskProgress.getExpectedRecords()
        && executionProgress.getProcessedRecords() <= engineTaskProgress.getProcessedRecords()
        && isValidProcessedRecords(engineTaskProgress.getProcessedRecords(), engineTaskProgress.getSuccessRecords(),
        engineTaskProgress.getFailRecords(), engineTaskProgress.getUnchangedRecords(), engineTaskProgress.getDuplicateRecords())
        && engineTaskProgress.getWarningRecords() == 0
        && engineTaskProgress.getDuplicateRecords() == 0
        && engineTaskProgress.getUnchangedRecords() == 0
        && engineTaskProgress.getExpectedDepublishRecords() == 0
        && engineTaskProgress.getSuccessDepublishRecords() == 0
        && engineTaskProgress.getFailDepublishRecords() == 0
        && engineTaskProgress.getProcessedDepublishRecords() == 0
    ) {
      //log the case before to see only the case
      logExecutionProgressWithHeader(executionProgress, plugin, "ß");
      logEngineTaskProgress(engineTaskProgress, plugin, "ß");

      executionProgress.setExpectedRecords(engineTaskProgress.getExpectedRecords());
      executionProgress.setProcessedRecords(engineTaskProgress.getProcessedRecords());
      executionProgress.setSuccessRecords(engineTaskProgress.getSuccessRecords());
      executionProgress.setFailRecords(engineTaskProgress.getFailRecords());

      // log after the fixed case here
      logExecutionProgressWithHeader(executionProgress, plugin, "€");
      logEngineTaskProgress(engineTaskProgress, plugin, "€");
      return executionProgress;
    }
    return null;
  }

  private static void updateCaseNo3(ExecutionProgress executionProgress, EngineTaskProgress engineTaskProgress) {
    // update metis when expectedRecords == -1
    // update processedRecords, SuccessRecords and FailedRecords
    if (executionProgress.getExpectedRecords() == -1) {
      executionProgress.setExpectedRecords(engineTaskProgress.getExpectedRecords());
      executionProgress.setProcessedRecords(engineTaskProgress.getProcessedRecords());
      executionProgress.setSuccessRecords(engineTaskProgress.getSuccessRecords());
      executionProgress.setFailRecords(engineTaskProgress.getFailRecords());
    }
  }

  private static void updateCaseNo2(ExecutionProgress executionProgress, EngineTaskProgress engineTaskProgress) {
    // case 2.
    // update executionProgress FailDepublishRecords with ecloud FailDepublishRecords
    executionProgress.setFailDepublishRecords(engineTaskProgress.getFailDepublishRecords());
  }

  private static ExecutionProgress updateCaseNo1(EngineTaskProgress engineTaskProgress, ExecutionProgress executionProgress,
      AbstractMetisPlugin<?> plugin) {
    // case 1.
    // update engineTaskProgress Warning and Duplicate to zero
    if (engineTaskProgress.getDuplicateRecords() == -1 && engineTaskProgress.getWarningRecords() == -1
        && executionProgress.getSuccessRecords() == 0
        && executionProgress.getFailRecords() == 0
        && executionProgress.getWarningRecords() == 0
        && executionProgress.getDuplicateRecords() == 0
        && executionProgress.getUnchangedRecords() == 0
        && executionProgress.getExpectedDepublishRecords() == 0
        && executionProgress.getSuccessDepublishRecords() == 0
        && executionProgress.getFailDepublishRecords() == 0
        && executionProgress.getProcessedDepublishRecords() == 0) {
      //log the case before to see only the case
      logExecutionProgressWithHeader(executionProgress, plugin, "ß");
      logEngineTaskProgress(engineTaskProgress, plugin, "ß");
      // update executionProgress Success with ecloud engineTaskProgress Success
      executionProgress.setSuccessRecords(engineTaskProgress.getSuccessRecords());
      // log after the fixed case here
      logExecutionProgressWithHeader(executionProgress, plugin, "€");
      logEngineTaskProgress(engineTaskProgress, plugin, "€");
      return executionProgress;
    }
    return null;
  }

  private static String logEngineTaskProgress(EngineTaskProgress engineTaskProgress, AbstractMetisPlugin<?> plugin,
      String logType) {
    String lineFeed = String.format("%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|",
        String.format("%25s", "eCloud"),
        String.format("%25d", engineTaskProgress.getExpectedRecords()),
        String.format("%25d", engineTaskProgress.getProcessedRecords()),
        String.format("%25d", engineTaskProgress.getSuccessRecords()),
        String.format("%25d", engineTaskProgress.getFailRecords()),
        String.format("%25d", engineTaskProgress.getWarningRecords()),
        String.format("%25d", engineTaskProgress.getDuplicateRecords()),
        String.format("%25d", engineTaskProgress.getUnchangedRecords()),
        String.format("%25d", engineTaskProgress.getExpectedDepublishRecords()),
        String.format("%25d", engineTaskProgress.getSuccessDepublishRecords()),
        String.format("%25d", engineTaskProgress.getFailDepublishRecords()),
        String.format("%25d", engineTaskProgress.getProcessedDepublishRecords()),
        plugin.getId(),
        plugin.getPluginStatus().name(),
        validInvalidSign(
            isValidExpectedRecords(engineTaskProgress.getProcessedRecords(), engineTaskProgress.getExpectedRecords(),
                plugin.getPluginStatus())),
        validInvalidSign(isValidProcessedRecords(engineTaskProgress.getProcessedRecords(),
            engineTaskProgress.getSuccessRecords(), engineTaskProgress.getFailRecords(),
            engineTaskProgress.getUnchangedRecords(),
            engineTaskProgress.getDuplicateRecords() == -1 ? 0 : engineTaskProgress.getDuplicateRecords())
            && isValidProcessedRecordsVsExpectedRecords(engineTaskProgress.getProcessedRecords(),
            engineTaskProgress.getExpectedRecords(), plugin.getPluginStatus())),
        validInvalidSign(isValidSuccessRecords(engineTaskProgress.getSuccessRecords())),
        validInvalidSign(isValidFailedRecords(engineTaskProgress.getFailRecords())),
        validInvalidSign(
            isValidWarningRecords(engineTaskProgress.getWarningRecords() == -1 ? 0 : engineTaskProgress.getWarningRecords())),
        validInvalidSign(isValidDuplicateRecords(
            engineTaskProgress.getDuplicateRecords() == -1 ? 0 : engineTaskProgress.getDuplicateRecords())),
        validInvalidSign(isValidUnchangedRecords(engineTaskProgress.getUnchangedRecords())),
        validInvalidSign(isValidExpectedDepublishRecords(engineTaskProgress.getExpectedDepublishRecords())),
        validInvalidSign(isValidSuccessDepublishRecords(engineTaskProgress.getSuccessDepublishRecords())),
        validInvalidSign(isValidFailedDepublishRecords(engineTaskProgress.getFailDepublishRecords())),
        validInvalidSign(
            isValidProcessedDepublishRecords(engineTaskProgress.getProcessedDepublishRecords(),
                engineTaskProgress.getSuccessDepublishRecords(), engineTaskProgress.getFailDepublishRecords())
                && isValidProcessedRecordsVsExpectedRecords(engineTaskProgress.getProcessedDepublishRecords(),
                engineTaskProgress.getExpectedDepublishRecords(), plugin.getPluginStatus())));
    log.info("{}{}", logType, lineFeed);
    return lineFeed;
  }

  private static String validInvalidSign(boolean value) {
    return value ? "✅ valid" : "❌ invalid";
  }

  private static String logExecutionProgressWithHeader(ExecutionProgress executionProgress, AbstractMetisPlugin<?> plugin,
      String logType) {
    log.info("{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|",
        String.format("%25s", "System"),
        String.format("%25s", "ExpectedRecords"),
        String.format("%25s", "ProcessedRecords"),
        String.format("%25s", "SuccessRecords"),
        String.format("%25s", "FailRecords"),
        String.format("%25s", "WarningRecords"),
        String.format("%25s", "DuplicateRecords"),
        String.format("%25s", "UnchangedRecords"),
        String.format("%25s", "ExpectedDepublishRecords"),
        String.format("%25s", "SuccessDepublishRecords"),
        String.format("%25s", "FailDepublishRecords"),
        String.format("%25s", "ProcessedDepublishRecords"),
        String.format("%25s", "metis-pluginId"),
        String.format("%25s", "metis-pluginStatus"),
        String.format("%25s", "validExpectedRecords"),
        String.format("%25s", "validProcessedRecords"),
        String.format("%25s", "validSuccessRecords"),
        String.format("%25s", "validFailRecords"),
        String.format("%25s", "validWarningRecords"),
        String.format("%25s", "validDuplicateRecords"),
        String.format("%25s", "validUnchangedRecords"),
        String.format("%25s", "validExpectedDepubRecords"),
        String.format("%25s", "validSuccessDepubRecords"),
        String.format("%25s", "validFailedDepubRecords"),
        String.format("%25s", "validProcessedDepuRecords"));

    log.info("{}{}", logType, ("-".repeat(26) + "|").repeat(25));
    String lineFeed = String.format("%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|%s|",
        String.format("%25s", "Metis"),
        String.format("%25d", executionProgress.getExpectedRecords()),
        String.format("%25d", executionProgress.getProcessedRecords()),
        String.format("%25d", executionProgress.getSuccessRecords()),
        String.format("%25d", executionProgress.getFailRecords()),
        String.format("%25d", executionProgress.getWarningRecords()),
        String.format("%25d", executionProgress.getDuplicateRecords()),
        String.format("%25d", executionProgress.getUnchangedRecords()),
        String.format("%25d", executionProgress.getExpectedDepublishRecords()),
        String.format("%25d", executionProgress.getSuccessDepublishRecords()),
        String.format("%25d", executionProgress.getFailDepublishRecords()),
        String.format("%25d", executionProgress.getProcessedDepublishRecords()),
        plugin.getId(),
        plugin.getPluginStatus().name(),
        validInvalidSign(isValidExpectedRecords(executionProgress.getProcessedRecords(), executionProgress.getExpectedRecords(),
            plugin.getPluginStatus())),
        validInvalidSign(isValidProcessedRecords(executionProgress.getProcessedRecords(),
            executionProgress.getSuccessRecords(), executionProgress.getFailRecords(),
            executionProgress.getUnchangedRecords(), executionProgress.getDuplicateRecords())
            && isValidProcessedRecordsVsExpectedRecords(executionProgress.getProcessedRecords(),
            executionProgress.getExpectedRecords(), plugin.getPluginStatus())),
        validInvalidSign(isValidSuccessRecords(executionProgress.getSuccessRecords())),
        validInvalidSign(isValidFailedRecords(executionProgress.getFailRecords())),
        validInvalidSign(isValidWarningRecords(executionProgress.getWarningRecords())),
        validInvalidSign(isValidDuplicateRecords(executionProgress.getDuplicateRecords())),
        validInvalidSign(isValidUnchangedRecords(executionProgress.getUnchangedRecords())),
        validInvalidSign(isValidExpectedDepublishRecords(executionProgress.getExpectedDepublishRecords())),
        validInvalidSign(isValidSuccessDepublishRecords(executionProgress.getSuccessDepublishRecords())),
        validInvalidSign(isValidFailedDepublishRecords(executionProgress.getFailDepublishRecords())),
        validInvalidSign(
            isValidProcessedDepublishRecords(executionProgress.getProcessedDepublishRecords(),
                executionProgress.getSuccessDepublishRecords(), executionProgress.getFailDepublishRecords())
                && isValidProcessedRecordsVsExpectedRecords(executionProgress.getProcessedDepublishRecords(),
                executionProgress.getExpectedDepublishRecords(), plugin.getPluginStatus())));
    log.info("{}{}", logType, lineFeed);
    return lineFeed;
  }

  private boolean isProgressEqual(ExecutionProgress executionProgress, EngineTaskProgress engineTaskProgress) {
    return executionProgress.getExpectedRecords() == engineTaskProgress.getExpectedRecords() &&
        executionProgress.getProcessedRecords() == engineTaskProgress.getProcessedRecords() &&
        executionProgress.getSuccessRecords() == engineTaskProgress.getSuccessRecords() &&
        executionProgress.getFailRecords() == engineTaskProgress.getFailRecords() &&
        executionProgress.getWarningRecords() == engineTaskProgress.getWarningRecords() &&
        executionProgress.getDuplicateRecords() == engineTaskProgress.getDuplicateRecords() &&
        executionProgress.getUnchangedRecords() == engineTaskProgress.getUnchangedRecords() &&
        executionProgress.getExpectedDepublishRecords() == engineTaskProgress.getExpectedDepublishRecords() &&
        executionProgress.getProcessedDepublishRecords() == engineTaskProgress.getProcessedDepublishRecords() &&
        executionProgress.getSuccessDepublishRecords() == engineTaskProgress.getSuccessDepublishRecords() &&
        executionProgress.getFailDepublishRecords() == engineTaskProgress.getFailDepublishRecords();
  }

  /**
   * The type Workflow execution execution progress.
   */
  public record WorkflowExecutionExecutionProgress(WorkflowExecution workflowExecution, AbstractMetisPlugin<?> metisPlugin,
                                                   ExecutionProgress executionProgress) {

  }

  /**
   * The type Migration counter result.
   */
  public record MigrationCounterResult(ObjectId workflowId, String datasetId, Boolean success) {

  }


  /**
   * Process list.
   *
   * @param workflowExecutionEngineTaskProgressList the workflow execution engine task progress list
   * @return the list
   */
  public List<MigrationCounterResult> process(List<WorkflowExecutionExecutionProgress> workflowExecutionEngineTaskProgressList) {
    List<MigrationCounterResult> migrationCounterResults = new ArrayList<>();
    workflowExecutionEngineTaskProgressList.forEach(item -> {
      for (AbstractMetisPlugin<?> metisPlugin : item.workflowExecution.getMetisPlugins()) {
        if (metisPlugin instanceof AbstractExecutablePlugin<?>
            && Objects.equals(metisPlugin.getId(), item.metisPlugin.getId())) {
          log.info("Checking metisPlugin {} for update.", metisPlugin.getClass().getSimpleName());
          ExecutionProgress executionProgressTemp = ((AbstractExecutablePlugin<?>) metisPlugin).getExecutionProgress();
          ExecutionProgress executionProgress = new ExecutionProgress(executionProgressTemp);
          if (!executionProgress.equals(item.executionProgress)) {
            log.info("Updating metisPlugin & eCloud different {}", metisPlugin.getClass().getSimpleName());
            ((AbstractExecutablePlugin<?>) metisPlugin).setExecutionProgress(item.executionProgress);
            logExecutionProgressWithHeader(item.executionProgress, metisPlugin, "æ");
          }
        }
      }
      try {
        metisCoreMongoDao.getWorkflowExecutionDao().update(item.workflowExecution);
        migrationCounterResults.add(
            new MigrationCounterResult(item.workflowExecution.getId(), item.workflowExecution.getDatasetId(), true));
      } catch (RuntimeException ex) {
        log.error("error updating dataset: {}\r\n{}", item.workflowExecution().getDatasetId(), ex);
        migrationCounterResults.add(
            new MigrationCounterResult(item.workflowExecution.getId(), item.workflowExecution.getDatasetId(), false));
      }
    });
    return migrationCounterResults;
  }

  private static boolean isValidExpectedRecords(long processedRecords, long expectedRecords, PluginStatus pluginStatus) {
    return isPositiveValue(expectedRecords) && isValidProcessedRecordsVsExpectedRecords(processedRecords, expectedRecords,
        pluginStatus);
  }

  private static boolean isValidProcessedRecordsVsExpectedRecords(long processedRecords, long expectedRecords,
      PluginStatus pluginStatus) {
    if (PluginStatus.FINISHED.equals(pluginStatus)) {
      return processedRecords == expectedRecords;
    } else {
      return processedRecords <= expectedRecords;
    }
  }

  private static boolean isValidSuccessRecords(long value) {
    return isPositiveValue(value);
  }

  private static boolean isValidWarningRecords(long value) {
    return isPositiveValue(value);
  }

  private static boolean isValidDuplicateRecords(long value) {
    return isPositiveValue(value);
  }

  private static boolean isValidFailedRecords(long value) {
    return isPositiveValue(value);
  }

  private static boolean isValidUnchangedRecords(long value) {
    return isPositiveValue(value);
  }

  private static boolean isValidExpectedDepublishRecords(long value) {
    return isPositiveValue(value);
  }

  private static boolean isValidSuccessDepublishRecords(long value) {
    return isPositiveValue(value);
  }

  private static boolean isValidFailedDepublishRecords(long value) {
    return isPositiveValue(value);
  }

  private static boolean isPositiveValue(long value) {
    return value >= 0;
  }

  private static boolean isValidProcessedRecords(long value, long successRecords, long failRecords, long unchangedRecords,
      long duplicateRecords) {
    return value == successRecords + failRecords + unchangedRecords + duplicateRecords;
  }

  private static boolean isValidProcessedDepublishRecords(long value, long successDepublishRecords, long failDepublishRecords) {
    return value == successDepublishRecords + failDepublishRecords;
  }
}
