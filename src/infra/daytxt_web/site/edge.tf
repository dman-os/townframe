# What the public gateway needs to know about the app: its certificate and two routes. The HTTPS
# listener is not here. It is one entry of a Gateway that other sites share and that no OpenTofu state
# owns, and a resource for it here would delete the whole Gateway on destroy;
# `x/daytxt-deploy.ts listener` adds the entry by server-side apply and owns only that entry.

resource "kubernetes_manifest" "certificate" {
  manifest = {
    apiVersion = "cert-manager.io/v1"
    kind       = "Certificate"
    metadata = {
      # Beside the Gateway, which reads the secret, and where its port 80 listener accepts the
      # challenge's route.
      name      = "${local.namespace}-tls"
      namespace = var.gateway.namespace
      labels    = local.labels
    }
    spec = {
      secretName = "${local.namespace}-tls"
      dnsNames   = [var.site_host]
      issuerRef = {
        group = "cert-manager.io"
        kind  = "ClusterIssuer"
        name  = var.cluster_issuer
      }
    }
  }
}

# Port 80 accepts routes from the gateway's own namespace only, so the redirect lives there. The
# challenge's route is an exact path, which goes before this prefix.
resource "kubernetes_manifest" "http_redirect" {
  manifest = {
    apiVersion = "gateway.networking.k8s.io/v1"
    kind       = "HTTPRoute"
    metadata = {
      name      = "http-${local.namespace}-redirect"
      namespace = var.gateway.namespace
      labels    = local.labels
    }
    spec = {
      parentRefs = [{ name = var.gateway.name, namespace = var.gateway.namespace, sectionName = "http" }]
      hostnames  = [var.site_host]
      rules = [{
        matches = [{ path = { type = "PathPrefix", value = "/" } }]
        filters = [{
          type            = "RequestRedirect"
          requestRedirect = { scheme = "https", statusCode = 301 }
        }]
      }]
    }
  }
}

resource "kubernetes_manifest" "route" {
  depends_on = [kubernetes_deployment_v1.site]

  manifest = {
    apiVersion = "gateway.networking.k8s.io/v1"
    kind       = "HTTPRoute"
    metadata = {
      name      = local.name
      namespace = kubernetes_namespace_v1.site.metadata[0].name
      labels    = local.labels
    }
    spec = {
      parentRefs = [{ name = var.gateway.name, namespace = var.gateway.namespace, sectionName = "https-${local.namespace}" }]
      hostnames  = [var.site_host]
      rules = [{
        matches     = [{ path = { type = "PathPrefix", value = "/" } }]
        backendRefs = [{ name = kubernetes_service_v1.site.metadata[0].name, port = local.port }]
        # Envoy otherwise ends a response after 15 seconds, and the largest file takes longer than
        # that to reach a phone on a slow connection. "0s" is no limit.
        timeouts = { request = "0s" }
      }]
    }
  }
}
