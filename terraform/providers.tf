# The Confluent provider is authenticated with a Cloud (Resource Management)
# API key + secret. This key must belong to an OrganizationAdmin so it can
# create environments, clusters, service accounts, role bindings, etc.
provider "confluent" {
  cloud_api_key    = var.confluent_cloud_api_key
  cloud_api_secret = var.confluent_cloud_api_secret
}
