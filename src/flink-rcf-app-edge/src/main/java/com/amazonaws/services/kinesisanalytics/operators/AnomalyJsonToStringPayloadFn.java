/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.operators;


import com.amazonaws.services.kinesisanalytics.StreamingJob;
import com.amazonaws.services.kinesisanalytics.utils.ModelSnapshotManager;
import com.amazonaws.services.timestream.TimestreamPoint;
import com.amazonaws.services.timestreamwrite.model.MeasureValueType;
import com.google.common.reflect.TypeToken;
import com.google.gson.Gson;
import com.google.gson.JsonElement;

import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@SuppressWarnings("serial")
public class AnomalyJsonToStringPayloadFn extends RichMapFunction<String, String> implements CheckpointedFunction {
	protected final ParameterTool parameter;
	private final Logger logger = LoggerFactory.getLogger(getClass());
	private transient ListState<String> checkPointedState;

	public AnomalyJsonToStringPayloadFn(ParameterTool parameter) {
    	this.parameter = parameter;
    }

	StreamingJob overallAnomalyRunner1;
	StreamingJob overallAnomalyRunner2;
	StreamingJob overallAnomalyRunner3;

	private transient ModelSnapshotManager snapshotManager1;
	private transient ModelSnapshotManager snapshotManager2;
	private transient ModelSnapshotManager snapshotManager3;

	private volatile boolean restoredFromSnapshot = false;

	@Override
	public void open(Configuration parameters) throws Exception {
		String taskId = String.valueOf(getRuntimeContext().getIndexOfThisSubtask());
		String streamName = parameter.get("ggSourceStreamName", "TesimSourceStream");

		snapshotManager1 = new ModelSnapshotManager("rcf-model-" + streamName + "-" + taskId + "-stream6");
		snapshotManager2 = new ModelSnapshotManager("rcf-model-" + streamName + "-" + taskId + "-stream9");
		snapshotManager3 = new ModelSnapshotManager("rcf-model-" + streamName + "-" + taskId + "-stream11");

		overallAnomalyRunner1 = new StreamingJob(parameter);
		overallAnomalyRunner2 = new StreamingJob(parameter);
		overallAnomalyRunner3 = new StreamingJob(parameter);

		AnomalyDetector.ModelState state1 = snapshotManager1.loadSnapshot();
		AnomalyDetector.ModelState state2 = snapshotManager2.loadSnapshot();
		AnomalyDetector.ModelState state3 = snapshotManager3.loadSnapshot();

		int loadedCount = 0;
		if (state1 != null) {
			overallAnomalyRunner1.loadModelState(state1);
			loadedCount++;
		}
		if (state2 != null) {
			overallAnomalyRunner2.loadModelState(state2);
			loadedCount++;
		}
		if (state3 != null) {
			overallAnomalyRunner3.loadModelState(state3);
			loadedCount++;
		}

		if (loadedCount > 0) {
			restoredFromSnapshot = true;
			logger.info("Successfully restored {} model(s) from local snapshot cache", loadedCount);
		} else {
			logger.info("No valid snapshots found, all models will start fresh");
		}

		super.open(parameters);
	}

	private static enum measureTypes {
		CONTINUOUS, SAMPLED_REACTOR_FEED_STREAM6, SAMPLED_PURGE_GAS_ANALYSIS_STREAM9, SAMPLED_PRODUCT_ANALYSIS_STREAM11;
	}

	public static ArrayList<String> tepMeasureVariables(measureTypes val) {

		ArrayList<String> cont_process_measurements = new ArrayList<String>();
		ArrayList<String> reactor_feed_analysis_stream6 = new ArrayList<String>();
		ArrayList<String> purge_gas_analysis_stream9 = new ArrayList<String>();
		ArrayList<String> product_analysis_stream11 = new ArrayList<String>();
		for (int i = 1; i <= 41; i++) {
			if (i <= 22)
				cont_process_measurements.add("xmeas_" + i);
			if (i >= 23 && i <= 28)
				reactor_feed_analysis_stream6.add("xmeas_" + i);
			if (i >= 29 && i <= 36)
				purge_gas_analysis_stream9.add("xmeas_" + i);
			if (i >= 37 && i <= 41)
				product_analysis_stream11.add("xmeas_" + i);
		}
		switch (val) {
		case CONTINUOUS:
			return cont_process_measurements;
		case SAMPLED_REACTOR_FEED_STREAM6:
			return reactor_feed_analysis_stream6;
		case SAMPLED_PURGE_GAS_ANALYSIS_STREAM9:
			return purge_gas_analysis_stream9;
		case SAMPLED_PRODUCT_ANALYSIS_STREAM11:
			return product_analysis_stream11;
		}
		return null;
	}

	@Override
	public String map(String jsonString) {
			HashMap<String, Object> map = new Gson().fromJson(jsonString,
					new TypeToken<HashMap<String, JsonElement>>() {
					}.getType());
			Map<String, String> analyzedMeasures1 = new HashMap<>(map.size());
			Map<String, String> analyzedMeasures2 = new HashMap<>(map.size());
			Map<String, String> analyzedMeasures3 = new HashMap<>(map.size());
			Map<String, String> timestreamMeasures = new HashMap<>(map.size());
			timestreamMeasures.put("proc_time_ms", String.valueOf(Instant.now().toEpochMilli()));

			ArrayList<String> group1 = tepMeasureVariables(measureTypes.SAMPLED_REACTOR_FEED_STREAM6);
			ArrayList<String> group2 = tepMeasureVariables(measureTypes.SAMPLED_PURGE_GAS_ANALYSIS_STREAM9);
			ArrayList<String> group3 = tepMeasureVariables(measureTypes.SAMPLED_PRODUCT_ANALYSIS_STREAM11);


			for (Map.Entry<String, Object> entry : map.entrySet()) {
				String key = entry.getKey();
				String value = entry.getValue().toString();
				if(group1.contains(key)) {
					analyzedMeasures1.put(key, value);
					}
				if(group2.contains(key)) {
					analyzedMeasures2.put(key, value);
					}
				if(group3.contains(key)) {
					analyzedMeasures3.put(key, value);
					}
				else {
					timestreamMeasures.put(key, value);
				}
				}


			Double[] measureDoubleValues1 = new Double[analyzedMeasures1.size()];
			int i=0;
			for (Map.Entry<String, String> entry : analyzedMeasures1.entrySet()) {
				Double val = Double.parseDouble(entry.getValue());
				measureDoubleValues1[i]=val;
				i++;
			}
			List<String> anomalyScore1 = overallAnomalyRunner1.run(measureDoubleValues1);
			timestreamMeasures.put("anomaly_score_stream6", anomalyScore1.get(0));
			timestreamMeasures.put("warmup_flag_stream6", String.valueOf(overallAnomalyRunner1.isWarmingUp()));

			timestreamMeasures.putAll(analyzedMeasures1);

			Double[] measureDoubleValues2 = new Double[analyzedMeasures2.size()];
			i=0;
			for (Map.Entry<String, String> entry : analyzedMeasures2.entrySet()) {
				Double val = Double.parseDouble(entry.getValue());
				measureDoubleValues2[i]=val;
				i++;
			}
			List<String> anomalyScore2 = overallAnomalyRunner2.run(measureDoubleValues2);
			timestreamMeasures.put("anomaly_score_stream9", anomalyScore2.get(0));
			timestreamMeasures.put("warmup_flag_stream9", String.valueOf(overallAnomalyRunner2.isWarmingUp()));

			timestreamMeasures.putAll(analyzedMeasures2);

			Double[] measureDoubleValues3 = new Double[analyzedMeasures3.size()];
			i=0;
			for (Map.Entry<String, String> entry : analyzedMeasures3.entrySet()) {
				Double val = Double.parseDouble(entry.getValue());
				measureDoubleValues3[i]=val;
				i++;
			}
			List<String> anomalyScore3 = overallAnomalyRunner3.run(measureDoubleValues3);
			timestreamMeasures.put("anomaly_score_stream_11", anomalyScore3.get(0));
			timestreamMeasures.put("warmup_flag_stream11", String.valueOf(overallAnomalyRunner3.isWarmingUp()));

			timestreamMeasures.putAll(analyzedMeasures3);

			timestreamMeasures.put("restored_from_snapshot", String.valueOf(restoredFromSnapshot));

			String response =  new Gson().toJson(timestreamMeasures);
			return response;
	}

	@Override
	public void snapshotState(FunctionSnapshotContext functionSnapshotContext) throws Exception {
		logger.info("Checkpoint triggered, saving model snapshots. Checkpoint ID: {}", functionSnapshotContext.getCheckpointId());

		int savedCount = 0;
		AnomalyDetector.ModelState state1 = overallAnomalyRunner1.getModelState();
		AnomalyDetector.ModelState state2 = overallAnomalyRunner2.getModelState();
		AnomalyDetector.ModelState state3 = overallAnomalyRunner3.getModelState();

		if (state1 != null && snapshotManager1.saveSnapshot(state1)) {
			savedCount++;
		}
		if (state2 != null && snapshotManager2.saveSnapshot(state2)) {
			savedCount++;
		}
		if (state3 != null && snapshotManager3.saveSnapshot(state3)) {
			savedCount++;
		}

		logger.info("Saved {} model snapshots during checkpoint", savedCount);

		if (checkPointedState != null) {
			checkPointedState.clear();
			checkPointedState.add("warmup_markers_saved");
		}
	}

	@Override
	public void initializeState(FunctionInitializationContext functionInitializationContext) throws Exception {
		ListStateDescriptor<String> descriptor = new ListStateDescriptor<>("modelSnapshotMarker", String.class);
		checkPointedState = functionInitializationContext.getOperatorStateStore().getListState(descriptor);

		if (functionInitializationContext.isRestored()) {
			logger.info("Function is being restored from Flink checkpoint");
			for (String element : checkPointedState.get()) {
				logger.debug("Restored marker: {}", element);
			}
		}
	}

	public boolean isRestoredFromSnapshot() {
		return restoredFromSnapshot;
	}
}
