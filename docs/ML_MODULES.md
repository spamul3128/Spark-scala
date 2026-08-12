# Machine Learning Modules Guide

## 📚 Overview

This project contains **three layers** of ML learning, from fundamentals to distributed:

```
┌─────────────────────────────────────────────────────────────────────────┐
│                    ML LEARNING PROGRESSION                               │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                          │
│  Layer 1: BREEZE (Numerical Foundation)                                  │
│  ├── Linear Algebra (vectors, matrices, decompositions)                 │
│  ├── Statistics (distributions, correlation, normalization)             │
│  └── Optimization (gradient descent, normal equation)                   │
│                                                                          │
│  Layer 2: ML FROM SCRATCH (Algorithm Understanding)                      │
│  ├── Classification (KNN, Naive Bayes from scratch)                     │
│  ├── Regression (OLS, Ridge from scratch with normal equation)          │
│  └── Clustering (K-Means++ with silhouette scoring)                     │
│                                                                          │
│  Layer 3: SPARK MLLIB (Distributed Production)                          │
│  ├── Classification Pipeline (LogReg, DT, RF, GBT + tuning)            │
│  ├── Regression Pipeline (Linear, RF, GBT + feature engineering)        │
│  ├── Clustering (KMeans, Bisecting KMeans, GMM)                         │
│  ├── Feature Engineering Cookbook (20+ transformers)                     │
│  └── Recommendation Engine (ALS collaborative filtering)                │
│                                                                          │
└─────────────────────────────────────────────────────────────────────────┘
```

## 🚀 Running the Modules

### Breeze (runs locally, no Spark needed)
```bash
# All Breeze modules
./scripts/spark-cluster.sh submit breeze

# Individual modules
./scripts/spark-cluster.sh submit breeze-linalg     # Linear algebra
./scripts/spark-cluster.sh submit breeze-stats      # Statistics
./scripts/spark-cluster.sh submit breeze-optim      # Optimization
```

### ML From Scratch (runs locally, no Spark needed)
```bash
# All ML from scratch modules
./scripts/spark-cluster.sh submit smile

# Individual modules
./scripts/spark-cluster.sh submit smile-classify    # Classification
./scripts/spark-cluster.sh submit smile-regress     # Regression
./scripts/spark-cluster.sh submit smile-cluster     # Clustering
```

### Spark MLlib (requires Spark cluster)
```bash
# Start cluster first
./scripts/spark-cluster.sh start

# All MLlib modules
./scripts/spark-cluster.sh submit mllib

# Individual modules
./scripts/spark-cluster.sh submit mllib-classify    # Classification
./scripts/spark-cluster.sh submit mllib-regress     # Regression
./scripts/spark-cluster.sh submit mllib-cluster     # Clustering
./scripts/spark-cluster.sh submit mllib-features    # Feature engineering
./scripts/spark-cluster.sh submit mllib-recommend   # Recommendations
```

---

## 📊 Module Details

### Layer 1: Breeze - Numerical Computing Foundation

| Module | File | Topics |
|--------|------|--------|
| **Linear Algebra** | `breeze/BreezeLinearAlgebra.scala` | Vectors, matrices, eigenvalues, SVD, solving Ax=b |
| **Statistics** | `breeze/BreezeStatistics.scala` | Distributions (Gaussian, Poisson, Exponential), correlation, normalization |
| **Optimization** | `breeze/BreezeOptimization.scala` | Gradient descent, logistic regression, mini-batch SGD |

**Why learn Breeze?**
- Spark MLlib uses Breeze internally for linear algebra
- Understanding vector operations is essential for ML
- Same concepts as NumPy/SciPy in Python

### Layer 2: ML From Scratch - Algorithm Internals

| Module | File | Algorithms |
|--------|------|-----------|
| **Classification** | `smile/SmileClassification.scala` | KNN, Gaussian Naive Bayes, confusion matrix, precision/recall/F1 |
| **Regression** | `smile/SmileRegression.scala` | Simple LR, Multiple LR (normal equation), Ridge (L2) |
| **Clustering** | `smile/SmileClustering.scala` | K-Means++, elbow method, silhouette score |

**Why implement from scratch?**
- Interview questions: "Implement KNN/K-Means from scratch"
- Understand what happens inside `model.fit()`
- Debug model behavior by understanding math

### Layer 3: Spark MLlib - Distributed ML

| Module | File | Topics |
|--------|------|--------|
| **Classification** | `mllib/MLlibClassification.scala` | LogReg, DT, RF, GBT, CrossValidator, feature importance |
| **Regression** | `mllib/MLlibRegression.scala` | Linear, DT, RF, GBT regression, residual analysis |
| **Clustering** | `mllib/MLlibClustering.scala` | KMeans, BisectingKMeans, GMM, PCA, customer segmentation |
| **Feature Eng.** | `mllib/MLlibFeatureEngineering.scala` | 20+ transformers: encoders, scalers, TF-IDF, Word2Vec |
| **Recommendation** | `mllib/MLlibRecommendation.scala` | ALS collaborative filtering, top-N recs |

**Why Spark MLlib?**
- Production-scale ML on billions of rows
- Pipeline API for reproducible workflows
- Built-in cross-validation and hyperparameter tuning

---

## 📈 Datasets

| File | Records | Use Case |
|------|---------|----------|
| `data/ml/iris.csv` | 60 | Multi-class classification |
| `data/ml/housing.csv` | 40 | Regression (price prediction) |
| `data/ml/credit_risk.csv` | 30 | Binary classification (default) |
| `data/ml/customer_churn.csv` | 20 | Clustering & churn prediction |
| `data/ml/sales_forecast.csv` | 30 | Time-series regression |

---

## 🎯 Interview Preparation Path

### Fundamentals (Week 1)
1. `breeze-linalg` → Vectors, matrices, decompositions
2. `breeze-stats` → Distributions, normalization
3. `breeze-optim` → Gradient descent from scratch

### Algorithms (Week 2)
4. `smile-classify` → Implement KNN, Naive Bayes
5. `smile-regress` → Normal equation, Ridge regression
6. `smile-cluster` → K-Means++, silhouette score

### Production ML (Week 3)
7. `mllib-features` → Feature engineering patterns
8. `mllib-classify` → Full classification pipeline
9. `mllib-regress` → Regression + residual analysis
10. `mllib-cluster` → Customer segmentation
11. `mllib-recommend` → Recommendation system

### Common Interview Questions
- "Explain bias-variance tradeoff" → See Ridge vs OLS in `smile-regress`
- "Implement gradient descent" → See `breeze-optim`
- "How does K-Means work?" → See `smile-cluster` (full implementation)
- "Feature engineering for ML" → See `mllib-features` (20+ transforms)
- "When to use RF vs GBT?" → See comparison tables in `mllib-classify`

---

## 🔗 Connecting the Layers

```
From Scratch (understand)  →  Spark MLlib (scale)
─────────────────────────────────────────────────
KNN from scratch           →  (use KNN for feature engineering)
Naive Bayes from scratch   →  NaiveBayes in MLlib
Linear Regression          →  LinearRegression in MLlib
Ridge/LASSO                →  .setRegParam() .setElasticNetParam()
K-Means from scratch       →  KMeans in MLlib
Gradient Descent           →  .setMaxIter() .setStepSize()
Normal Equation            →  (used internally for small problems)
```

