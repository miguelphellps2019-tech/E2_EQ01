#!/usr/bin/env bash
# Destruye todos los recursos del proyecto. Uso: ./scripts/destroy.sh
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TF_DIR="${REPO_ROOT}/infrastructure/terraform"

# En CloudShell el home tiene 1 GB y el proveedor AWS ocupa ~700 MB descomprimido.
# Los proveedores se guardan en /tmp (más espacio, se borra al cerrar sesión;
# basta con volver a correr init). El estado terraform.tfstate sigue en el repo.
if [[ -z "${TF_DATA_DIR:-}" && "${AWS_EXECUTION_ENV:-}" == "CloudShell" ]]; then
  export TF_DATA_DIR="/tmp/terraform-data/$(basename "${REPO_ROOT}")"
fi

# La API key no se necesita para destruir, pero la variable debe existir.
export TF_VAR_api_key="${TF_VAR_api_key:-unused-on-destroy}"

terraform -chdir="${TF_DIR}" init -input=false
terraform -chdir="${TF_DIR}" destroy
