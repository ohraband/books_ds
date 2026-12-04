#!/usr/bin/env bash
set -euo pipefail

# Export values for Airflow Docker images
export IMAGE_NAME="ghcr.io/ohraband/books_ds"
export IMAGE_TAG="latest"
export NAMESPACE="airflow"
export RELEASE_NAME="airflow"

# Apply Kubernetes secrets (if changed)
kubectl apply -f k8s/secrets/git-secrets.yaml \
    --namespace "$NAMESPACE"

# Upgrade Airflow using Helm (keeps existing cluster, PV, and PVC)
helm upgrade "$RELEASE_NAME" apache-airflow/airflow \
    --namespace "$NAMESPACE" \
    -f chart/values-override-persistence.yaml \
    --set-string images.airflow.repository="$IMAGE_NAME" \
    --set-string images.airflow.tag="$IMAGE_TAG" \
    --set-string images.airflow.pullPolicy="Always" \
    --debug \
    --wait \
    --timeout 10m

# Force pods to pull the fresh 'latest' image from GHCR
kubectl rollout restart deployment -n "$NAMESPACE"
kubectl rollout status deployment -n "$NAMESPACE" --timeout=5m

# Wait for API server rollout
kubectl rollout status deployment/"$RELEASE_NAME"-api-server \
    --namespace "$NAMESPACE" \
    --timeout=300s

# Port forward the API server
kubectl port-forward svc/"$RELEASE_NAME"-api-server \
    8080:8080 \
    --namespace "$NAMESPACE"
