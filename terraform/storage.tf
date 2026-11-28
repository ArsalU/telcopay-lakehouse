resource "random_id" "bucket_suffix" {
  byte_length = 4
}

resource "google_storage_bucket" "lake_prod" {
  name                        = "telcopay-prod-${random_id.bucket_suffix.hex}"
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true

  versioning {
    enabled = true
  }

  lifecycle_rule {
    action {
      type = "AbortIncompleteMultipartUpload"
    }
    condition {
      age = 7
    }
  }

  lifecycle {
    prevent_destroy = true
  }
}

resource "google_service_account" "lakehouse_sa" {
  account_id   = "telcopay-lakehouse-engine"
  display_name = "Service Account for TelcoPay Lakehouse Host and Ingestion Engine"
}

resource "google_storage_bucket_iam_member" "lake_prod_admin" {
  bucket = google_storage_bucket.lake_prod.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_service_account.lakehouse_sa.email}"
}

resource "google_storage_hmac_key" "clickhouse_gcs_key" {
  service_account_email = google_service_account.lakehouse_sa.email
}
