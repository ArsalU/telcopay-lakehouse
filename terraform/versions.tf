terraform {
  required_version = ">= 1.5.0"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 5.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.5"
    }
  }
  backend "gcs" {
    # Injected via -backend-config="bucket=telcopay-tfstate-<PROJECT_ID>" during init
    prefix = "lakehouse/production"
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
  zone    = var.zone
}
