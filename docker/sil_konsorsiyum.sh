#!/usr/bin/env bash
# Sunumdan sonra konsorsiyumun tüm bulut kaynaklarını siler (geri alınamaz).
#   GCP_PROJECT_ID=dlm-gate bash docker/sil_konsorsiyum.sh

set -euo pipefail
PROJE="${GCP_PROJECT_ID:?GCP_PROJECT_ID tanımlayın}"
BOLGE="${GCP_REGION:-europe-west1}"
gc() { gcloud --project "${PROJE}" --quiet "$@"; }

echo "Silinecek: 4 Cloud Run servisi, banka-a/b/c Firestore veritabanları, panel anahtarı (Secret Manager), 4 servis hesabı, dlm-gate imaj deposu."
read -rp "Onaylıyor musunuz? (evet yazın): " ONAY
[ "${ONAY}" = "evet" ] || { echo "İptal edildi."; exit 1; }

for s in koordinator banka-a banka-b banka-c; do gc run services delete "dlm-${s}" --region "${BOLGE}" || true; done
for b in a b c; do gc firestore databases delete --database="banka-${b}" || true; done
gc secrets delete panel-anahtari || true
for s in koordinator banka-a banka-b banka-c; do gc iam service-accounts delete "dlm-${s}@${PROJE}.iam.gserviceaccount.com" || true; done
gc artifacts repositories delete dlm-gate --location "${BOLGE}" || true
echo "Bitti. Projede kalan koşullu IAM bağlamaları silinen hesaplara ait olduğu için etkisizdir."
