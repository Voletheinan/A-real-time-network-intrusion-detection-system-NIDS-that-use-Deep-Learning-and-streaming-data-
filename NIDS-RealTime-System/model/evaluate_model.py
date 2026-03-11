"""
Model Evaluation Module
Evaluation metrics and visualization for NIDS model
"""

import numpy as np
import pandas as pd
from typing import Dict, List, Optional, Tuple
import json
import os

import tensorflow as tf
from sklearn.metrics import (
    classification_report, confusion_matrix, accuracy_score,
    precision_score, recall_score, f1_score, roc_auc_score,
    precision_recall_curve, roc_curve
)
import matplotlib.pyplot as plt
import seaborn as sns


class ModelEvaluator:
    """Class for evaluating NIDS model performance"""
    
    def __init__(self, model: tf.keras.Model, class_names: Optional[List[str]] = None):
        """
        Initialize ModelEvaluator
        
        Args:
            model: Trained Keras model
            class_names: List of class names for labels
        """
        self.model = model
        self.class_names = class_names
        self.metrics: Dict = {}
        self.predictions = None
        self.probabilities = None
    
    def predict(self, X: np.ndarray) -> Tuple[np.ndarray, np.ndarray]:
        """
        Make predictions on data
        
        Args:
            X: Input features
            
        Returns:
            Tuple of (predicted classes, probabilities)
        """
        # Reshape if needed
        if len(X.shape) == 2:
            X = X.reshape(X.shape[0], 1, X.shape[1])
        
        self.probabilities = self.model.predict(X)
        self.predictions = np.argmax(self.probabilities, axis=1)
        
        return self.predictions, self.probabilities
    
    def evaluate(self, X: np.ndarray, y_true: np.ndarray) -> Dict:
        """
        Comprehensive model evaluation
        
        Args:
            X: Input features
            y_true: True labels
            
        Returns:
            Dictionary of evaluation metrics
        """
        # Get predictions
        y_pred, y_prob = self.predict(X)
        
        # Calculate metrics
        self.metrics = {
            'accuracy': accuracy_score(y_true, y_pred),
            'precision_weighted': precision_score(y_true, y_pred, average='weighted'),
            'recall_weighted': recall_score(y_true, y_pred, average='weighted'),
            'f1_weighted': f1_score(y_true, y_pred, average='weighted'),
            'precision_macro': precision_score(y_true, y_pred, average='macro'),
            'recall_macro': recall_score(y_true, y_pred, average='macro'),
            'f1_macro': f1_score(y_true, y_pred, average='macro'),
        }
        
        # Per-class metrics
        precision_per_class = precision_score(y_true, y_pred, average=None)
        recall_per_class = recall_score(y_true, y_pred, average=None)
        f1_per_class = f1_score(y_true, y_pred, average=None)
        
        for i, (p, r, f) in enumerate(zip(precision_per_class, recall_per_class, f1_per_class)):
            class_name = self.class_names[i] if self.class_names else f"class_{i}"
            self.metrics[f'{class_name}_precision'] = p
            self.metrics[f'{class_name}_recall'] = r
            self.metrics[f'{class_name}_f1'] = f
        
        # Print summary
        self._print_metrics_summary()
        
        return self.metrics
    
    def _print_metrics_summary(self) -> None:
        """Print metrics summary"""
        print("\n" + "="*60)
        print("MODEL EVALUATION SUMMARY")
        print("="*60)
        print(f"\nOverall Accuracy: {self.metrics['accuracy']:.4f}")
        print(f"\nWeighted Metrics:")
        print(f"  Precision: {self.metrics['precision_weighted']:.4f}")
        print(f"  Recall:    {self.metrics['recall_weighted']:.4f}")
        print(f"  F1-Score:  {self.metrics['f1_weighted']:.4f}")
        print(f"\nMacro Metrics:")
        print(f"  Precision: {self.metrics['precision_macro']:.4f}")
        print(f"  Recall:    {self.metrics['recall_macro']:.4f}")
        print(f"  F1-Score:  {self.metrics['f1_macro']:.4f}")
        print("="*60)
    
    def classification_report(self, X: np.ndarray, y_true: np.ndarray) -> str:
        """
        Generate detailed classification report
        
        Args:
            X: Input features
            y_true: True labels
            
        Returns:
            Classification report string
        """
        if self.predictions is None:
            self.predict(X)
        
        report = classification_report(
            y_true, self.predictions,
            target_names=self.class_names
        )
        print("\nClassification Report:")
        print(report)
        return report
    
    def confusion_matrix(self, X: np.ndarray, y_true: np.ndarray,
                         save_path: Optional[str] = None) -> np.ndarray:
        """
        Generate and plot confusion matrix
        
        Args:
            X: Input features
            y_true: True labels
            save_path: Optional path to save figure
            
        Returns:
            Confusion matrix array
        """
        if self.predictions is None:
            self.predict(X)
        
        cm = confusion_matrix(y_true, self.predictions)
        
        # Plot
        plt.figure(figsize=(10, 8))
        sns.heatmap(
            cm, annot=True, fmt='d', cmap='Blues',
            xticklabels=self.class_names,
            yticklabels=self.class_names
        )
        plt.title('Confusion Matrix')
        plt.xlabel('Predicted')
        plt.ylabel('Actual')
        plt.tight_layout()
        
        if save_path:
            plt.savefig(save_path, dpi=300, bbox_inches='tight')
            print(f"Confusion matrix saved to {save_path}")
        
        plt.show()
        return cm
    
    def plot_training_history(self, history: Dict, save_path: Optional[str] = None) -> None:
        """
        Plot training history
        
        Args:
            history: Training history dictionary
            save_path: Optional path to save figure
        """
        fig, axes = plt.subplots(1, 2, figsize=(14, 5))
        
        # Loss plot
        axes[0].plot(history['loss'], label='Training Loss')
        axes[0].plot(history['val_loss'], label='Validation Loss')
        axes[0].set_title('Model Loss')
        axes[0].set_xlabel('Epoch')
        axes[0].set_ylabel('Loss')
        axes[0].legend()
        axes[0].grid(True)
        
        # Accuracy plot
        axes[1].plot(history['accuracy'], label='Training Accuracy')
        axes[1].plot(history['val_accuracy'], label='Validation Accuracy')
        axes[1].set_title('Model Accuracy')
        axes[1].set_xlabel('Epoch')
        axes[1].set_ylabel('Accuracy')
        axes[1].legend()
        axes[1].grid(True)
        
        plt.tight_layout()
        
        if save_path:
            plt.savefig(save_path, dpi=300, bbox_inches='tight')
            print(f"Training history plot saved to {save_path}")
        
        plt.show()
    
    def save_metrics(self, filepath: str) -> None:
        """Save metrics to JSON file"""
        os.makedirs(os.path.dirname(filepath), exist_ok=True)
        with open(filepath, 'w') as f:
            json.dump(self.metrics, f, indent=2)
        print(f"Metrics saved to {filepath}")
    
    def get_detection_rate(self, X: np.ndarray, y_true: np.ndarray,
                           attack_classes: List[int]) -> Dict:
        """
        Calculate attack detection rate
        
        Args:
            X: Input features
            y_true: True labels
            attack_classes: List of class indices that are attacks
            
        Returns:
            Dictionary with detection rates
        """
        if self.predictions is None:
            self.predict(X)
        
        # Identify attack samples
        is_attack_true = np.isin(y_true, attack_classes)
        is_attack_pred = np.isin(self.predictions, attack_classes)
        
        # True attacks detected
        true_attacks = np.sum(is_attack_true)
        detected_attacks = np.sum(is_attack_true & is_attack_pred)
        
        # False positives (normal classified as attack)
        normal_samples = np.sum(~is_attack_true)
        false_alarms = np.sum(~is_attack_true & is_attack_pred)
        
        detection_rates = {
            'detection_rate': detected_attacks / true_attacks if true_attacks > 0 else 0,
            'false_alarm_rate': false_alarms / normal_samples if normal_samples > 0 else 0,
            'true_attacks': int(true_attacks),
            'detected_attacks': int(detected_attacks),
            'false_alarms': int(false_alarms)
        }
        
        print(f"\nAttack Detection Metrics:")
        print(f"  Detection Rate: {detection_rates['detection_rate']:.4f}")
        print(f"  False Alarm Rate: {detection_rates['false_alarm_rate']:.4f}")
        
        return detection_rates


def evaluate_model(model_path: str, test_data_path: str,
                   target_column: str = 'label',
                   class_names: Optional[List[str]] = None) -> Dict:
    """
    Main function to evaluate trained model
    
    Args:
        model_path: Path to saved model
        test_data_path: Path to test data CSV
        target_column: Name of target column
        class_names: Optional list of class names
        
    Returns:
        Dictionary of evaluation metrics
    """
    # Load model
    print(f"Loading model from {model_path}...")
    model = tf.keras.models.load_model(model_path)
    
    # Load test data
    print(f"Loading test data from {test_data_path}...")
    test_df = pd.read_csv(test_data_path)
    
    X_test = test_df.drop(columns=[target_column]).values
    y_test = test_df[target_column].values
    
    # Evaluate
    evaluator = ModelEvaluator(model, class_names)
    metrics = evaluator.evaluate(X_test, y_test)
    evaluator.classification_report(X_test, y_test)
    
    return metrics


if __name__ == "__main__":
    import sys
    
    if len(sys.argv) >= 3:
        evaluate_model(
            model_path=sys.argv[1],
            test_data_path=sys.argv[2]
        )
    else:
        print("Usage: python evaluate_model.py <model_path> <test_data.csv>")
