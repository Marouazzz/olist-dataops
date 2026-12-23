# Tell Terraform which plugin it needs, and which cluster to talk to.
terraform {
  required_version = ">= 1.5"

  required_providers {
    kubernetes = {
      source  = "hashicorp/kubernetes"
      version = "~> 3.0"
    }
  }
}

provider "kubernetes" {
  config_path = "~/.kube/config"

  # Always use the local kind cluster, never another cluster on this computer.
  config_context = "kind-olist"
}
