/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.operators;

import java.io.PrintWriter;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedList;
import java.util.List;
import java.util.Queue;
import java.util.function.Function;

import org.apache.flink.api.java.utils.ParameterTool;
import com.amazon.randomcutforest.RandomCutForest;
import com.amazon.randomcutforest.runner.LineTransformer;
import com.amazon.randomcutforest.util.ShingleBuilder;

public class AnomalyDetector {
    protected final ParameterTool parameter;
    protected final Function<RandomCutForest, LineTransformer> algorithmInitializer;
    protected LineTransformer algorithm;
    protected ShingleBuilder shingleBuilder;
    protected double[] pointBuffer;
    protected double[] shingleBuffer;
    protected long totalUpdates = 0;
    protected int warmupSampleCount;
    protected volatile boolean isWarmingUp = true;
    protected Queue<double[]> trainingDataWindow;
    protected int maxTrainingDataWindowSize;

    public AnomalyDetector(ParameterTool parameter, Function<RandomCutForest, LineTransformer> algorithmInitializer) {
    	this.parameter = parameter;
        this.algorithmInitializer = algorithmInitializer;
        this.warmupSampleCount = Integer.parseInt(parameter.get("RcfWarmupSampleCount", "256"));
        this.maxTrainingDataWindowSize = Integer.parseInt(parameter.get("RcfSnapshotWindowSize", "512"));
        this.trainingDataWindow = new LinkedList<>();
    }

    public static class ModelState implements Serializable {
        private static final long serialVersionUID = 1L;
        public List<double[]> trainingData;
        public double[] pointBuffer;
        public double[] shingleBuffer;
        public double[] shinglePoints;
        public int shingleCurrentSize;
        public long totalUpdates;
        public int dimensions;
        public int shingleSize;
        public boolean shingleCyclic;
        public boolean isWarmingUp;
        public int warmupSampleCount;
        public int numberOfTrees;
        public int sampleSize;
        public double lambda;
        public int randomSeed;

        public ModelState() {}
    }

    public ModelState getModelState() {
        if (pointBuffer == null) {
            return null;
        }

        ModelState state = new ModelState();

        synchronized (trainingDataWindow) {
            state.trainingData = new ArrayList<>(trainingDataWindow);
        }

        state.pointBuffer = pointBuffer != null ? Arrays.copyOf(pointBuffer, pointBuffer.length) : null;
        state.shingleBuffer = shingleBuffer != null ? Arrays.copyOf(shingleBuffer, shingleBuffer.length) : null;

        if (shingleBuilder != null) {
            state.shinglePoints = extractShinglePoints(shingleBuilder);
            state.shingleCurrentSize = shingleBuilder.isFull() ? shingleBuilder.getShingledPointSize() : getCurrentShinglePointCount(shingleBuilder);
        }

        state.totalUpdates = totalUpdates;
        state.dimensions = pointBuffer != null ? pointBuffer.length : 0;
        state.shingleSize = Integer.parseInt(parameter.get("RcfShingleSize", "1"));
        state.shingleCyclic = Boolean.parseBoolean(parameter.get("RcfShingleCyclic", "false"));
        state.isWarmingUp = isWarmingUp;
        state.warmupSampleCount = warmupSampleCount;
        state.numberOfTrees = Integer.parseInt(parameter.get("RcfNumberOfTrees", "50"));
        state.sampleSize = Integer.parseInt(parameter.get("RcfSampleSize", "128"));
        state.lambda = Double.parseDouble(parameter.get("RcfLambda", "0.00078125"));
        state.randomSeed = Integer.parseInt(parameter.get("RcfRandomSeed", "42"));

        return state;
    }

    public void loadModelState(ModelState state) {
        if (state == null || state.trainingData == null || state.trainingData.isEmpty()) {
            return;
        }

        prepareAlgorithm(state.dimensions);

        for (double[] dataPoint : state.trainingData) {
            Double[] values = new Double[dataPoint.length];
            for (int i = 0; i < dataPoint.length; i++) {
                values[i] = dataPoint[i];
            }
            processLineForReplay(values);
        }

        if (state.pointBuffer != null) {
            pointBuffer = Arrays.copyOf(state.pointBuffer, state.pointBuffer.length);
        }
        if (state.shingleBuffer != null) {
            shingleBuffer = Arrays.copyOf(state.shingleBuffer, state.shingleBuffer.length);
        }

        if (state.shinglePoints != null && shingleBuilder != null) {
            restoreShinglePoints(shingleBuilder, state.shinglePoints, state.shingleCurrentSize);
        }

        totalUpdates = state.totalUpdates;
        warmupSampleCount = state.warmupSampleCount;
        isWarmingUp = state.isWarmingUp;
    }

    public boolean isWarmingUp() {
        return isWarmingUp;
    }

    public long getTotalUpdates() {
        return totalUpdates;
    }

    private double[] extractShinglePoints(ShingleBuilder shingleBuilder) {
        try {
            java.lang.reflect.Field pointsField = ShingleBuilder.class.getDeclaredField("points");
            pointsField.setAccessible(true);
            return (double[]) pointsField.get(shingleBuilder);
        } catch (Exception e) {
            return null;
        }
    }

    private int getCurrentShinglePointCount(ShingleBuilder shingleBuilder) {
        try {
            java.lang.reflect.Field sizeField = ShingleBuilder.class.getDeclaredField("currentSize");
            sizeField.setAccessible(true);
            return sizeField.getInt(shingleBuilder);
        } catch (Exception e) {
            return 0;
        }
    }

    private void restoreShinglePoints(ShingleBuilder shingleBuilder, double[] points, int currentSize) {
        try {
            java.lang.reflect.Field pointsField = ShingleBuilder.class.getDeclaredField("points");
            pointsField.setAccessible(true);
            double[] existingPoints = (double[]) pointsField.get(shingleBuilder);
            System.arraycopy(points, 0, existingPoints, 0, Math.min(points.length, existingPoints.length));

            java.lang.reflect.Field sizeField = ShingleBuilder.class.getDeclaredField("currentSize");
            sizeField.setAccessible(true);
            sizeField.setInt(shingleBuilder, currentSize);
        } catch (Exception e) {
        }
    }

    public List<String> run(Double[] values) {
        if (pointBuffer == null) {
            prepareAlgorithm(values.length);
        }

        double[] rawValues = new double[values.length];
        for (int i = 0; i < values.length; i++) {
            rawValues[i] = values[i];
        }
        synchronized (trainingDataWindow) {
            trainingDataWindow.offer(rawValues);
            while (trainingDataWindow.size() > maxTrainingDataWindowSize) {
                trainingDataWindow.poll();
            }
        }

        List<String> result = processLine(values);

        totalUpdates++;
        if (isWarmingUp && totalUpdates >= warmupSampleCount) {
            isWarmingUp = false;
        }

        return result;
    }

    private void processLineForReplay(Double[] values) {
        if (values.length != pointBuffer.length) {
            return;
        }

        addPoint(values);
        shingleBuilder.addPoint(pointBuffer);

        if (shingleBuilder.isFull()) {
            shingleBuilder.getShingle(shingleBuffer);
            algorithm.getResultValues(shingleBuffer);
        }
    }

    protected void prepareAlgorithm(int dimensions) {
        pointBuffer = new double[dimensions];
        shingleBuilder = new ShingleBuilder(dimensions, Integer.parseInt(parameter.get("RcfShingleSize", "1")),
        		Boolean.parseBoolean(parameter.get("RcfShingleCyclic", "false")));
        shingleBuffer = new double[shingleBuilder.getShingledPointSize()];

        RandomCutForest forest = RandomCutForest.builder()
        		.numberOfTrees(Integer.parseInt(parameter.get("RcfNumberOfTrees", "50")))
                .sampleSize(Integer.parseInt(parameter.get("RcfSampleSize", "128")))
                .dimensions(shingleBuilder.getShingledPointSize())
                .lambda(Double.parseDouble(parameter.get("RcfLambda", "0.00078125")))
                .randomSeed(Integer.parseInt(parameter.get("RcfRandomSeed", "42")))
                .build();

        algorithm = algorithmInitializer.apply(forest);
    }

    protected List<String> processLine(Double[] values) {
        if (values.length != pointBuffer.length) {
            throw new IllegalArgumentException(
                    String.format("Wrong number of values. Exected %d but found %d.",
                            pointBuffer.length, values.length));
        }

        addPoint(values);
        shingleBuilder.addPoint(pointBuffer);

        List<String> result;
        if (shingleBuilder.isFull()) {
            shingleBuilder.getShingle(shingleBuffer);
            result = algorithm.getResultValues(shingleBuffer);
        } else {
            result = algorithm.getEmptyResultValue();
        }

		return result;
    }

    protected void addPoint(Double[] val) {
        for (int i = 0; i < pointBuffer.length; i++) {
            pointBuffer[i] = val[i];
        }
    }

    protected void finish(PrintWriter out) {

    }

    protected int getPointSize() {
        return pointBuffer != null ? pointBuffer.length : 0;
    }

    protected int getShingleSize() {
        return shingleBuffer != null ? shingleBuffer.length : 0;
    }
}
