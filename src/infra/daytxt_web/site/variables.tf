variable "env_slug" {
  type        = string
  description = "Environment, the prefix of the namespace."
}

variable "site_host" {
  type        = string
  description = "Public hostname. A browser keeps its identity and drawers under this name, so changing it leaves every reader's data behind."
}

variable "site_image" {
  type        = string
  description = "The release's image, by digest."

  validation {
    condition     = can(regex("@sha256:[0-9a-f]{64}$", var.site_image))
    error_message = "site_image must be pinned by digest (name@sha256:...)."
  }
}

variable "relay_host" {
  type        = string
  description = "Host of the Iroh transport relay browsers meet through. Empty: no peers."
  default     = ""

  validation {
    # A final dot is accepted and stripped by the server: the web node dials the undotted
    # spelling, which Firefox's policy matching requires (see `tools/daytxt-web/Caddyfile`).
    condition     = can(regex("^([a-z0-9.-]+(:[0-9]+)?)?$", var.relay_host))
    error_message = "relay_host is a host, with a port if it is not 443, and no scheme or path."
  }
}

variable "gateway" {
  type        = object({ name = string, namespace = string })
  description = "The cluster's shared public gateway."
  default     = { name = "main-gateway", namespace = "envoy-gateway" }
}

variable "cluster_issuer" {
  type        = string
  description = "The cert-manager issuer of public certificates (HTTP-01 through the gateway)."
  default     = "letsencrypt-prd"
}

variable "registry" {
  type        = string
  description = "The cluster's private registry, as its container runtime knows it."
  default     = "registry.fabricacorp.com"
}
