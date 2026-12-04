#!/usr/bin/env bash
set -euo pipefail

# Create or replace a Kind cluster
kind delete cluster --name kind || true
kind create cluster \
    --name kind \
    --image kindest/node:v1.29.4 \
    --config k8s/clusters/kind-cluster.yaml

# Add Airflow to Helm repo
helm repo add apache-airflow https://airflow.apache.org --force-update
helm repo update
helm show values apache-airflow/airflow > chart/values-example.yaml

# Export values for Airflow Docker images
export IMAGE_NAME="ghcr.io/ohraband/books_ds"
export IMAGE_TAG="latest"
export NAMESPACE="airflow"
export RELEASE_NAME="airflow"

# Create namespace
kubectl create namespace "$NAMESPACE" \
    --dry-run=client -o yaml | kubectl apply -f -

# Apply Kubernetes secrets
kubectl apply -f k8s/secrets/git-secrets.yaml \
    --namespace "$NAMESPACE"

kubectl delete pvc airflow-logs-pvc -n "$NAMESPACE" --ignore-not-found=true
kubectl delete pv airflow-logs-pv --ignore-not-found=true

# Apply persistent volumes
kubectl apply -f k8s/volumes/airflow-logs-pv.yaml
kubectl apply -f k8s/volumes/airflow-logs-pvc.yaml



# Install or upgrade Airflow using Helm
helm upgrade --install "$RELEASE_NAME" apache-airflow/airflow \
    --namespace "$NAMESPACE" \
    -f chart/values-override-persistence.yaml \
    --set-string images.airflow.repository="$IMAGE_NAME" \
    --set-string images.airflow.tag="$IMAGE_TAG" \
    --debug \
    --wait \
    --timeout 10m

# Wait for API server rollout
kubectl rollout status deployment/"$RELEASE_NAME"-api-server \
    --namespace "$NAMESPACE" \
    --timeout=300s

# Port forward the API server
kubectl port-forward svc/"$RELEASE_NAME"-api-server \
    8080:8080 \
    --namespace "$NAMESPACE"
