/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.utils;

import com.amazonaws.services.kinesisanalytics.operators.AnomalyDetector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.zip.CRC32;

public class ModelSnapshotManager {
    private static final Logger logger = LoggerFactory.getLogger(ModelSnapshotManager.class);
    private static final String SNAPSHOT_DIR = System.getProperty("java.io.tmpdir", "/tmp") + "/rcf-model-snapshots";
    private static final String SNAPSHOT_FILE_SUFFIX = ".rcf.snapshot";
    private static final long MAX_SNAPSHOT_AGE_MS = 24 * 60 * 60 * 1000;

    private final String snapshotId;
    private final Path snapshotDir;

    public ModelSnapshotManager(String snapshotId) {
        this.snapshotId = snapshotId;
        this.snapshotDir = Paths.get(SNAPSHOT_DIR);
        ensureSnapshotDirExists();
    }

    private void ensureSnapshotDirExists() {
        try {
            if (!Files.exists(snapshotDir)) {
                Files.createDirectories(snapshotDir);
                logger.info("Created snapshot directory: {}", snapshotDir);
            }
        } catch (IOException e) {
            logger.error("Failed to create snapshot directory: {}", snapshotDir, e);
        }
    }

    public boolean saveSnapshot(AnomalyDetector.ModelState state) {
        Path snapshotFile = getSnapshotFilePath();
        Path tempFile = snapshotFile.resolveSibling(snapshotFile.getFileName() + ".tmp");

        try {
            byte[] serializedState = serializeState(state);
            long checksum = calculateChecksum(serializedState);

            try (DataOutputStream dos = new DataOutputStream(new FileOutputStream(tempFile.toFile()))) {
                dos.writeLong(checksum);
                dos.writeLong(System.currentTimeMillis());
                dos.writeInt(serializedState.length);
                dos.write(serializedState);
            }

            Files.move(tempFile, snapshotFile, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            logger.info("Successfully saved model snapshot: {}, size: {} bytes", snapshotFile, serializedState.length);
            cleanupOldSnapshots();
            return true;
        } catch (Exception e) {
            logger.error("Failed to save model snapshot: {}", snapshotFile, e);
            try {
                Files.deleteIfExists(tempFile);
            } catch (IOException ex) {
                logger.warn("Failed to delete temp file: {}", tempFile, ex);
            }
            return false;
        }
    }

    public AnomalyDetector.ModelState loadSnapshot() {
        Path snapshotFile = getSnapshotFilePath();

        if (!Files.exists(snapshotFile)) {
            logger.info("No snapshot found for: {}", snapshotId);
            return null;
        }

        try {
            byte[] fileContent = Files.readAllBytes(snapshotFile);

            if (fileContent.length < 16) {
                logger.warn("Snapshot file is too small, considered corrupted: {}", snapshotFile);
                deleteSnapshot();
                return null;
            }

            try (DataInputStream dis = new DataInputStream(new ByteArrayInputStream(fileContent))) {
                long storedChecksum = dis.readLong();
                long timestamp = dis.readLong();
                int dataLength = dis.readInt();

                if (System.currentTimeMillis() - timestamp > MAX_SNAPSHOT_AGE_MS) {
                    logger.warn("Snapshot is too old ({} ms), will create new model", System.currentTimeMillis() - timestamp);
                    deleteSnapshot();
                    return null;
                }

                byte[] serializedState = new byte[dataLength];
                int bytesRead = dis.read(serializedState);

                if (bytesRead != dataLength) {
                    logger.warn("Incomplete snapshot data, expected {} bytes, got {}", dataLength, bytesRead);
                    deleteSnapshot();
                    return null;
                }

                long calculatedChecksum = calculateChecksum(serializedState);
                if (calculatedChecksum != storedChecksum) {
                    logger.warn("Snapshot checksum mismatch, stored: {}, calculated: {}", storedChecksum, calculatedChecksum);
                    deleteSnapshot();
                    return null;
                }

                AnomalyDetector.ModelState state = deserializeState(serializedState);
                logger.info("Successfully loaded model snapshot: {}, timestamp: {}", snapshotFile, timestamp);
                return state;
            }
        } catch (Exception e) {
            logger.error("Failed to load model snapshot: {}, will create new model", snapshotFile, e);
            deleteSnapshot();
            return null;
        }
    }

    public boolean deleteSnapshot() {
        Path snapshotFile = getSnapshotFilePath();
        try {
            boolean deleted = Files.deleteIfExists(snapshotFile);
            if (deleted) {
                logger.info("Deleted corrupted/old snapshot: {}", snapshotFile);
            }
            return deleted;
        } catch (IOException e) {
            logger.error("Failed to delete snapshot: {}", snapshotFile, e);
            return false;
        }
    }

    public boolean hasValidSnapshot() {
        Path snapshotFile = getSnapshotFilePath();
        if (!Files.exists(snapshotFile)) {
            return false;
        }
        try {
            long fileSize = Files.size(snapshotFile);
            return fileSize > 16;
        } catch (IOException e) {
            return false;
        }
    }

    private Path getSnapshotFilePath() {
        return snapshotDir.resolve(snapshotId + SNAPSHOT_FILE_SUFFIX);
    }

    private byte[] serializeState(AnomalyDetector.ModelState state) throws IOException {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             ObjectOutputStream oos = new ObjectOutputStream(baos)) {
            oos.writeObject(state);
            oos.flush();
            return baos.toByteArray();
        }
    }

    @SuppressWarnings("unchecked")
    private AnomalyDetector.ModelState deserializeState(byte[] data) throws IOException, ClassNotFoundException {
        try (ByteArrayInputStream bais = new ByteArrayInputStream(data);
             ObjectInputStream ois = new ObjectInputStream(bais)) {
            return (AnomalyDetector.ModelState) ois.readObject();
        }
    }

    private long calculateChecksum(byte[] data) {
        CRC32 crc = new CRC32();
        crc.update(data);
        return crc.getValue();
    }

    private void cleanupOldSnapshots() {
        try {
            Files.list(snapshotDir)
                    .filter(path -> path.toString().endsWith(SNAPSHOT_FILE_SUFFIX))
                    .filter(path -> {
                        try {
                            return Files.getLastModifiedTime(path).toMillis() < System.currentTimeMillis() - MAX_SNAPSHOT_AGE_MS;
                        } catch (IOException e) {
                            return false;
                        }
                    })
                    .forEach(path -> {
                        try {
                            Files.delete(path);
                            logger.info("Cleaned up old snapshot: {}", path);
                        } catch (IOException e) {
                            logger.warn("Failed to clean up old snapshot: {}", path, e);
                        }
                    });
        } catch (IOException e) {
            logger.warn("Failed to cleanup old snapshots", e);
        }
    }
}
