variable "name_suffix" {
  description = "Short random suffix that makes the namespace name unique worldwide, for example a1b2c3."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9]{4,12}$", var.name_suffix))
    error_message = "Use 4 to 12 lower-case letters or digits."
  }
}

variable "location" {
  description = "Azure region for every resource."
  type        = string
  default     = "uksouth"
}

variable "topic" {
  description = "Event hub name. Kafka clients use it as the topic name."
  type        = string
  default     = "orders.events.v1"
}

variable "partition_count" {
  description = "Partitions for the event hub. Cannot be reduced later on the Standard tier."
  type        = number
  default     = 2
}

variable "retention_days" {
  description = "Days Event Hubs keeps events. One day is enough for a test run."
  type        = number
  default     = 1
}

variable "tags" {
  description = "Tags on every resource."
  type        = map(string)
  default     = { project = "streaming-lakehouse-reference", variant = "azure", purpose = "trial" }
}
