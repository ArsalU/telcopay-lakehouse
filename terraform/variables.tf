variable "project_id" {
  description = "Target GCP Project ID"
  type        = string
}

variable "region" {
  description = "Target region for compute and analytical storage"
  type        = string
  default     = "us-central1"
}

variable "zone" {
  description = "Target availability zone"
  type        = string
  default     = "us-central1-a"
}

variable "admin_ip" {
  description = "Authorized administrative CIDR block for SSH access (must be an explicit operator CIDR or GCP IAP range 35.235.240.0/20; never 0.0.0.0/0)"
  type        = string

  validation {
    condition     = var.admin_ip != "0.0.0.0/0" && can(cidrhost(var.admin_ip, 0))
    error_message = "admin_ip must be a valid explicit CIDR block and cannot default to wide-open 0.0.0.0/0."
  }
}

variable "is_spot" {
  description = "Use Spot/Preemptible VM (must remain false for stateful financial clearing nodes)"
  type        = bool
  default     = false

  validation {
    condition     = var.is_spot == false
    error_message = "Stateful financial clearing nodes cannot run on Spot/Preemptible VMs (is_spot must remain false)."
  }
}

variable "enable_disk_snapshots" {
  description = "Enable automated daily GCP disk snapshots (opt-in to maintain $0.00 resting snapshot billing)"
  type        = bool
  default     = false
}
