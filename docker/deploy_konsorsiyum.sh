#!/usr/bin/env bash
# DLM-Gate v1 konsorsiyumunu Cloud Run'a kurar: 3 banka + 1 koordinatör, tek imaj, 4 ayrı servis.
#
#   GCP_PROJECT_ID=dlm-gate bash docker/deploy_konsorsiyum.sh
#
# Her bankanın kendi servis hesabı ve kendi Firestore veritabanı (IAM koşuluyla yalnızca ona açık) vardır.
# Gemini, Vertex AI üzerinden bankanın kendi servis kimliğiyle çağrılır: API anahtarı yoktur, kullanım
# projenin GCP faturasına yazılır. Bankalar herkese kapalıdır; yalnızca koordinatör (ve ağaçta A → C için
# Banka A) kimlik jetonuyla çağırabilir. Panel anahtarı Secret Manager'da durur.
# Betik tekrar çalıştırılabilir: var olan kaynaklar atlanır.

set -euo pipefail
cd "$(dirname "$0")/.."

PROJE="${GCP_PROJECT_ID:?GCP_PROJECT_ID tanımlayın}"
BOLGE="${GCP_REGION:-europe-west1}"
BUTCE_BIT="${BUTCE_BIT:-6}"
GEMINI_MODEL="${GEMINI_MODEL:-gemini-3.5-flash-lite}"
VERTEX_BOLGE="${VERTEX_BOLGE:-global}"
BANKA_MAX_ORNEK="${BANKA_MAX_ORNEK:-1}"   # >1 olursa aynı bankanın kopyaları defteri Firestore OCC ile paylaşır
IMAJ="${BOLGE}-docker.pkg.dev/${PROJE}/dlm-gate/konsorsiyum:$(date +%Y%m%d-%H%M%S)"
gc() { gcloud --project "${PROJE}" --quiet "$@"; }

echo "[1/8] API'ler açılıyor..."
gc services enable run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com \
  firestore.googleapis.com secretmanager.googleapis.com aiplatform.googleapis.com

echo "[2/8] Artifact Registry deposu ve imaj (Cloud Build)..."
gc artifacts repositories describe dlm-gate --location "${BOLGE}" >/dev/null 2>&1 || \
  gc artifacts repositories create dlm-gate --repository-format=docker --location "${BOLGE}"
gc builds submit --tag "${IMAJ}" .

echo "[3/8] Servis hesapları..."
for sa in koordinator banka-a banka-b banka-c; do
  gc iam service-accounts describe "dlm-${sa}@${PROJE}.iam.gserviceaccount.com" >/dev/null 2>&1 || \
    gc iam service-accounts create "dlm-${sa}" --display-name "DLM-Gate ${sa}"
done
SA() { echo "dlm-$1@${PROJE}.iam.gserviceaccount.com"; }

echo "[4/8] Bankaya özel Firestore veritabanları, IAM koşulları ve Vertex AI izni..."
for b in a b c; do
  gc firestore databases describe --database="banka-${b}" >/dev/null 2>&1 || \
    gc firestore databases create --database="banka-${b}" --location="${BOLGE}" --type=firestore-native
  gc projects add-iam-policy-binding "${PROJE}" \
    --member="serviceAccount:$(SA banka-${b})" --role="roles/datastore.user" \
    --condition="expression=resource.name==\"projects/${PROJE}/databases/banka-${b}\",title=yalnizca-banka-${b}" >/dev/null
  gc projects add-iam-policy-binding "${PROJE}" \
    --member="serviceAccount:$(SA banka-${b})" --role="roles/aiplatform.user" --condition=None >/dev/null
done
# Koordinatördeki planlayıcı da Vertex'i çağırır (yalnızca analistin metnini görür, müşteri verisini değil)
gc projects add-iam-policy-binding "${PROJE}" \
  --member="serviceAccount:$(SA koordinator)" --role="roles/aiplatform.user" --condition=None >/dev/null

echo "[5/8] Secret Manager: panel anahtarı..."
if ! gc secrets describe panel-anahtari >/dev/null 2>&1; then
  head -c 12 /dev/urandom | od -An -tx1 | tr -d ' \n' | gc secrets create panel-anahtari --data-file=- --replication-policy=automatic
fi
gc secrets add-iam-policy-binding panel-anahtari --member="serviceAccount:$(SA koordinator)" \
  --role="roles/secretmanager.secretAccessor" >/dev/null

echo "[6/8] Banka servisleri (kimlik doğrulamasız erişime kapalı)..."
for b in a b c; do
  B="$(echo ${b} | tr a-z A-Z)"
  gc run deploy "dlm-banka-${b}" --image "${IMAJ}" --region "${BOLGE}" \
    --service-account "$(SA banka-${b})" --no-allow-unauthenticated \
    --command python --args="-m,src.konsorsiyum.banka" \
    --min-instances=0 --max-instances="${BANKA_MAX_ORNEK}" --memory=512Mi --cpu=1 --timeout=60 \
    --set-env-vars="BANKA=${B},GCP_PROJECT_ID=${PROJE},FIRESTORE_DB=banka-${b},BUTCE_BIT=${BUTCE_BIT},GEMINI_ARKA_UC=vertex,GEMINI_MODEL=${GEMINI_MODEL},VERTEX_BOLGE=${VERTEX_BOLGE},KIMLIK_DOGRULAMA=cloudrun"
done
URL() { gc run services describe "dlm-$1" --region "${BOLGE}" --format='value(status.url)'; }

echo "[7/8] Koordinatör ve panel..."
gc run deploy dlm-koordinator --image "${IMAJ}" --region "${BOLGE}" \
  --service-account "$(SA koordinator)" --allow-unauthenticated \
  --command python --args="-m,src.konsorsiyum.koordinator" \
  --min-instances=0 --max-instances=1 --memory=512Mi --cpu=1 --timeout=300 \
  --set-env-vars="BANKA_URL_A=$(URL banka-a),BANKA_URL_B=$(URL banka-b),BANKA_URL_C=$(URL banka-c),KIMLIK_DOGRULAMA=cloudrun,GCP_PROJECT_ID=${PROJE},GEMINI_ARKA_UC=vertex,GEMINI_MODEL=${GEMINI_MODEL},VERTEX_BOLGE=${VERTEX_BOLGE}" \
  --set-secrets="PANEL_ANAHTARI=panel-anahtari:latest"

echo "[8/8] Servisler arası çağrı izinleri (run.invoker)..."
for b in a b c; do
  gc run services add-iam-policy-binding "dlm-banka-${b}" --region "${BOLGE}" \
    --member="serviceAccount:$(SA koordinator)" --role="roles/run.invoker" >/dev/null
done
gc run services add-iam-policy-binding dlm-banka-c --region "${BOLGE}" \
  --member="serviceAccount:$(SA banka-a)" --role="roles/run.invoker" >/dev/null

echo
echo "Kurulum bitti. Panel (anahtarlı adres, kimseyle paylaşmayın):"
echo "  $(URL koordinator)/?anahtar=$(gc secrets versions access latest --secret=panel-anahtari)"
echo "Loglar: Cloud Logging'de jsonPayload.sorgu_id ile bir sorgunun 4 servisteki izi görülür."
echo "Sunumdan sonra silmek için: bash docker/sil_konsorsiyum.sh"
