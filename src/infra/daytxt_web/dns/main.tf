# The one public DNS record of the app. It has a state of its own so that nothing done to the site
# can move or remove the name, and nothing here touches the zone's other records.

terraform {
  required_version = ">= 1.7.0"
  required_providers {
    infomaniak = {
      source  = "Infomaniak/infomaniak"
      version = "~> 1.2.1"
    }
  }
}

variable "infomaniak_token" {
  type        = string
  sensitive   = true
  description = "Infomaniak API token with DNS rights on the zone (TF_VAR_infomaniak_token)."
}

variable "zone" {
  type    = string
  default = "fabricacorp.com"
}

variable "site_host" {
  type = string

  validation {
    condition     = endswith(var.site_host, ".${var.zone}")
    error_message = "site_host must be a name in the zone."
  }
}

variable "edge_ipv4" {
  type        = string
  description = "Public IPv4 address of the host the gateway runs on."

  validation {
    condition     = can(cidrhost("${var.edge_ipv4}/32", 0)) && !can(regex("^(10\\.|127\\.|100\\.(6[4-9]|[7-9][0-9]|1[01][0-9]|12[0-7])\\.|169\\.254\\.|192\\.168\\.|172\\.(1[6-9]|2[0-9]|3[01])\\.)", var.edge_ipv4))
    error_message = "edge_ipv4 must be a public IPv4 address, not a private or tailnet one."
  }
}

provider "infomaniak" {
  host  = "https://api.infomaniak.com"
  token = var.infomaniak_token
}

resource "infomaniak_record" "site" {
  zone_fqdn = var.zone
  source    = trimsuffix(var.site_host, ".${var.zone}")
  type      = "A"
  target    = var.edge_ipv4
  ttl       = 300

  lifecycle {
    ignore_changes  = [data]
    prevent_destroy = true
  }
}
