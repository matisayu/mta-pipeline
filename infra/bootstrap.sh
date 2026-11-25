#!/usr/bin/env bash
# One-time setup of the Terraform remote state storage. Run after: az login
# Skip this if infra/backend.hcl already exists and the state storage account is still there.
set -euo pipefail

LOCATION="${LOCATION:-eastus2}"
RG="rg-mtapipe-tfstate"
CONTAINER="tfstate"
SUFFIX="$(openssl rand -hex 3)"
SA="sttfstatemta${SUFFIX}"

SUB_ID="$(az account show --query id -o tsv)"
USER_ID="$(az ad signed-in-user show --query id -o tsv)"

echo "Registering resource providers..."
for ns in Microsoft.Storage Microsoft.Web Microsoft.Insights Microsoft.OperationalInsights; do
  az provider register --namespace "$ns" --wait
done

echo "Creating state resource group and storage account..."
az group create --name "$RG" --location "$LOCATION" --output none
az storage account create \
  --name "$SA" \
  --resource-group "$RG" \
  --location "$LOCATION" \
  --sku Standard_LRS \
  --kind StorageV2 \
  --min-tls-version TLS1_2 \
  --allow-blob-public-access false \
  --output none

SCOPE="$(az storage account show --name "$SA" --resource-group "$RG" --query id -o tsv)"
az role assignment create \
  --assignee-object-id "$USER_ID" \
  --assignee-principal-type User \
  --role "Storage Blob Data Contributor" \
  --scope "$SCOPE" \
  --output none

echo "Waiting for the role assignment to take effect..."
for i in $(seq 1 12); do
  if az storage container create --name "$CONTAINER" --account-name "$SA" --auth-mode login --output none 2>/dev/null; then
    break
  fi
  sleep 10
done

cat > "$(dirname "$0")/backend.hcl" << HCL
subscription_id      = "${SUB_ID}"
resource_group_name  = "${RG}"
storage_account_name = "${SA}"
container_name       = "${CONTAINER}"
use_azuread_auth     = true
HCL

echo "Done. Wrote infra/backend.hcl for storage account ${SA}."
