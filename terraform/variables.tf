variable "confluent_cloud_api_key" {
  description = "Confluent Cloud API Key (Resource Management / Cloud key owned by an OrganizationAdmin)."
  type        = string
  sensitive   = true
}

variable "confluent_cloud_api_secret" {
  description = "Confluent Cloud API Secret paired with confluent_cloud_api_key."
  type        = string
  sensitive   = true
}

variable "prefix" {
  description = "Short prefix applied to all created resource display names for easy identification."
  type        = string
  default     = "ba"
}

variable "environment_name" {
  description = "Display name of the Confluent Cloud environment."
  type        = string
  default     = "ba-data-mesh"
}

variable "cloud_provider" {
  description = "Cloud provider hosting the Kafka cluster and Flink pool."
  type        = string
  default     = "AWS"
}

variable "cloud_region" {
  description = "Cloud region. eu-central-1 (Frankfurt) keeps data inside Germany for GDPR."
  type        = string
  default     = "eu-central-1"
}

variable "stream_governance_package" {
  description = "Stream Governance package. ADVANCED is required for business metadata, tags and data portal features."
  type        = string
  default     = "ADVANCED"

  validation {
    condition     = contains(["ESSENTIALS", "ADVANCED"], var.stream_governance_package)
    error_message = "stream_governance_package must be ESSENTIALS or ADVANCED."
  }
}

variable "flink_max_cfu" {
  description = "Maximum Confluent Flink Units the compute pool can auto-scale to. Accepted: 5,10,20,30,40,50."
  type        = number
  default     = 10
}

variable "topic_partitions" {
  description = "Default partition count for operational topics."
  type        = number
  default     = 6
}
