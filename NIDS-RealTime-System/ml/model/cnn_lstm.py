from __future__ import annotations

import tensorflow as tf
from tensorflow.keras import layers, models


def build_cnn_lstm(num_features: int, num_classes: int) -> tf.keras.Model:
    inputs = layers.Input(shape=(1, num_features), name="input")

    x = layers.Conv1D(64, 1, activation="relu", padding="same")(inputs)
    x = layers.BatchNormalization()(x)
    x = layers.Conv1D(128, 1, activation="relu", padding="same")(x)
    x = layers.BatchNormalization()(x)

    x = layers.Bidirectional(layers.LSTM(64, return_sequences=True, dropout=0.2))(x)
    x = layers.Bidirectional(layers.LSTM(32, dropout=0.2))(x)

    x = layers.Dense(128, activation="relu")(x)
    x = layers.Dropout(0.3)(x)
    x = layers.Dense(64, activation="relu")(x)
    outputs = layers.Dense(num_classes, activation="softmax", name="output")(x)

    model = models.Model(inputs=inputs, outputs=outputs, name="nids_cnn_lstm")
    model.compile(
        optimizer=tf.keras.optimizers.Adam(learning_rate=1e-3),
        loss="sparse_categorical_crossentropy",
        metrics=["accuracy"],
    )
    return model
