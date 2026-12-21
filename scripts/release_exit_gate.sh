#!/usr/bin/env bash
# OSS Exit Gate NPM release script for GoogleCloudPlatform/cloud-for-marketing.
set -euo pipefail
umask 077

EXIT_GATE_PROJECT="oss-exit-gate-prod"
EXIT_GATE_LOCATION="us"
EXIT_GATE_REPO="cloud-for-marketing--npm"
EXIT_GATE_AR_URL="https://us-npm.pkg.dev/${EXIT_GATE_PROJECT}/${EXIT_GATE_REPO}/"
EXIT_GATE_MANIFEST_GCS="gs://oss-exit-gate-prod-projects-bucket/cloud-for-marketing/npm/manifests"

PKG_DIRS=(
  "marketing-analytics/activation/common-libs/nodejs-common"
  "marketing-analytics/activation/data-tasks-coordinator"
  "marketing-analytics/activation/gmp-googleads-connector"
  "marketing-analytics/activation/sheets-based-installer"
)

WORK_DIR="$(mktemp -d "${RUNNER_TEMP:-/tmp}/exit-gate-npm.XXXXXX")"
chmod 700 "${WORK_DIR}"
PACK_DIR="${WORK_DIR}/pack"
mkdir -m 700 -p "${PACK_DIR}"
NPMRC_TMP="${WORK_DIR}/.npmrc"
MANIFEST_FILE="${WORK_DIR}/manifest.json"

cleanup() {
  rm -rf "${WORK_DIR}"
}
trap cleanup EXIT

# Pack and inspect tarballs before requesting any GCP credentials so temporary
# credential or config files can never be bundled into published packages.
PACKAGES_JSON="[]"
STAGED_TARBALLS=()
STAGED_SHORTS=()
STAGED_VERSIONS=()

for dir in "${PKG_DIRS[@]}"; do
  NAME="$(jq -er .name "${dir}/package.json")"
  VERSION="$(jq -er .version "${dir}/package.json")"
  if [[ "${NAME}" != @google-cloud/* ]]; then
    echo "ERROR: Unexpected package scope for ${NAME} in ${dir}/package.json" >&2
    exit 1
  fi
  if npm view "${NAME}@${VERSION}" version --registry https://registry.npmjs.org >/dev/null 2>&1; then
    echo "Skipping ${NAME}@${VERSION} (already published on npmjs.org)"
    continue
  fi

  SHORT_NAME="${NAME#@google-cloud/}"
  echo "Packing ${NAME}@${VERSION} from ${dir}..."
  TARBALL_NAME="$(cd "${dir}" && npm pack --pack-destination "${PACK_DIR}" --silent | tail -n 1)"
  TARBALL="${PACK_DIR}/${TARBALL_NAME}"
  if [[ ! -f "${TARBALL}" ]]; then
    echo "ERROR: Expected tarball not found at ${TARBALL}" >&2
    exit 1
  fi

  TAR_ENTRIES="$(tar -tzf "${TARBALL}")"
  if grep -Eq '(^|/)(gha-creds-[^/]*\.json|\.npmrc|manifest\.json)$' <<< "${TAR_ENTRIES}"; then
    echo "ERROR: Refusing to stage ${TARBALL}: forbidden credential or config file found inside tarball." >&2
    exit 1
  fi

  STAGED_TARBALLS+=("${TARBALL}")
  STAGED_SHORTS+=("${SHORT_NAME}")
  STAGED_VERSIONS+=("${VERSION}")
  PACKAGES_JSON="$(jq -n --argjson cur "${PACKAGES_JSON}" --arg n "${SHORT_NAME}" --arg v "${VERSION}" '$cur + [{name: $n, version: $v}]')"
done

if [[ "${#STAGED_TARBALLS[@]}" -eq 0 ]]; then
  echo "All package versions are already published on npmjs.org. Nothing to release."
  exit 0
fi

ACCESS_TOKEN="$(gcloud auth print-access-token)"
if [[ -n "${GITHUB_ACTIONS:-}" ]]; then
  echo "::add-mask::${ACCESS_TOKEN}"
fi

(
  umask 077
  cat <<NPMRC > "${NPMRC_TMP}"
registry=${EXIT_GATE_AR_URL}
//us-npm.pkg.dev/${EXIT_GATE_PROJECT}/${EXIT_GATE_REPO}/:always-auth=true
//us-npm.pkg.dev/${EXIT_GATE_PROJECT}/${EXIT_GATE_REPO}/:_authToken=${ACCESS_TOKEN}
NPMRC
)
export NPM_CONFIG_USERCONFIG="${NPMRC_TMP}"

AR_PACKAGES="$(gcloud artifacts packages list \
  --project="${EXIT_GATE_PROJECT}" \
  --location="${EXIT_GATE_LOCATION}" \
  --repository="${EXIT_GATE_REPO}" \
  --format='value(name)' 2>/dev/null || true)"

for i in "${!STAGED_TARBALLS[@]}"; do
  TARBALL="${STAGED_TARBALLS[$i]}"
  SHORT_NAME="${STAGED_SHORTS[$i]}"
  VERSION="${STAGED_VERSIONS[$i]}"
  RAW_PKG="@google-cloud/${SHORT_NAME}"
  ENC_PKG="%40google-cloud%2F${SHORT_NAME}"

  MATCHED_PKG=""
  while IFS= read -r pkg_entry; do
    [[ -z "${pkg_entry}" ]] && continue
    pkg_id="${pkg_entry##*/packages/}"
    if [[ "${pkg_id}" == "${RAW_PKG}" || "${pkg_id}" == "${ENC_PKG}" ]]; then
      MATCHED_PKG="${pkg_id}"
      break
    fi
  done <<< "${AR_PACKAGES}"

  if [[ -n "${MATCHED_PKG}" ]] && gcloud artifacts versions describe "${VERSION}" \
      --package="${MATCHED_PKG}" \
      --project="${EXIT_GATE_PROJECT}" \
      --location="${EXIT_GATE_LOCATION}" \
      --repository="${EXIT_GATE_REPO}" >/dev/null 2>&1; then
    echo "Removing colliding staging version ${RAW_PKG}@${VERSION} from Artifact Registry..."
    gcloud artifacts versions delete "${VERSION}" \
      --package="${MATCHED_PKG}" \
      --project="${EXIT_GATE_PROJECT}" \
      --location="${EXIT_GATE_LOCATION}" \
      --repository="${EXIT_GATE_REPO}" \
      --delete-tags \
      --quiet
  fi

  echo "Staging ${RAW_PKG}@${VERSION} tarball to ${EXIT_GATE_AR_URL}..."
  npm publish "${TARBALL}" --registry="${EXIT_GATE_AR_URL}" --userconfig="${NPMRC_TMP}"
done

(
  umask 077
  jq -n --argjson pkgs "${PACKAGES_JSON}" '{
    publish_all: false,
    publishing_groups: [
      {
        namespace: "@google-cloud",
        packages: $pkgs
      }
    ],
    registry_config: {
      npm: {
        tags: ["latest"]
      }
    }
  }' > "${MANIFEST_FILE}"
)

MANIFEST_NAME="manifest-$(date -u +%Y%m%d-%H%M%S)-$$.json"
gcloud storage cp --if-generation-match=0 "${MANIFEST_FILE}" \
  "${EXIT_GATE_MANIFEST_GCS}/${MANIFEST_NAME}"
echo "Done! OSS Exit Gate release triggered for cloud-for-marketing/npm (${MANIFEST_NAME})."
