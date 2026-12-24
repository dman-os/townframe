# The app itself: files behind a web server. There is no volume and no database, because a reader's
# identity and drawers live in their own browser.

locals {
  name      = "daytxt-web"
  namespace = "${var.env_slug}-daytxt"
  port      = 8080
  labels = {
    "app.kubernetes.io/name"       = local.name
    "app.kubernetes.io/component"  = "static-site"
    "app.kubernetes.io/managed-by" = "opentofu"
  }
  selector = { "app.kubernetes.io/name" = local.name }
}

resource "kubernetes_namespace_v1" "site" {
  metadata {
    name   = local.namespace
    labels = local.labels
  }
}

data "kubernetes_secret_v1" "registry_auth" {
  metadata {
    name      = "registry-auth"
    namespace = "registry"
  }
}

resource "kubernetes_secret_v1" "image_pull" {
  metadata {
    name      = "registry-puller"
    namespace = kubernetes_namespace_v1.site.metadata[0].name
  }
  type = "kubernetes.io/dockerconfigjson"
  data = {
    ".dockerconfigjson" = jsonencode({
      auths = {
        (var.registry) = {
          username = "puller"
          password = data.kubernetes_secret_v1.registry_auth.data["puller-password"]
          auth     = base64encode("puller:${data.kubernetes_secret_v1.registry_auth.data["puller-password"]}")
        }
      }
    })
  }
}

resource "kubernetes_deployment_v1" "site" {
  metadata {
    name      = local.name
    namespace = kubernetes_namespace_v1.site.metadata[0].name
    labels    = local.labels
  }

  depends_on = [kubernetes_secret_v1.image_pull]

  spec {
    replicas = 2
    # How many earlier releases Kubernetes can go back to by itself.
    revision_history_limit = 5

    selector {
      match_labels = local.selector
    }

    # The new release answers before the old one goes, so an update has no gap.
    strategy {
      type = "RollingUpdate"
      rolling_update {
        max_surge       = 1
        max_unavailable = 0
      }
    }

    template {
      metadata {
        labels = local.selector
      }

      spec {
        automount_service_account_token = false
        enable_service_links            = false
        # A download that is under way when a release is replaced has this long to end.
        termination_grace_period_seconds = 60

        image_pull_secrets {
          name = kubernetes_secret_v1.image_pull.metadata[0].name
        }

        security_context {
          run_as_non_root = true
          run_as_user     = 65532
          run_as_group    = 65532
          seccomp_profile {
            type = "RuntimeDefault"
          }
        }

        container {
          name              = local.name
          image             = var.site_image
          image_pull_policy = "IfNotPresent"

          env {
            name  = "DAYTXT_RELAY_HOST"
            value = var.relay_host
          }

          security_context {
            allow_privilege_escalation = false
            read_only_root_filesystem  = true
            capabilities {
              drop = ["ALL"]
            }
          }

          port {
            name           = "http"
            container_port = local.port
          }

          readiness_probe {
            http_get {
              path = "/healthz"
              port = "http"
            }
            period_seconds    = 10
            timeout_seconds   = 3
            failure_threshold = 3
          }

          liveness_probe {
            http_get {
              path = "/healthz"
              port = "http"
            }
            initial_delay_seconds = 5
            period_seconds        = 15
            timeout_seconds       = 3
            failure_threshold     = 3
          }

          resources {
            requests = {
              cpu    = "25m"
              memory = "32Mi"
            }
            limits = {
              cpu    = "500m"
              memory = "128Mi"
            }
          }
        }
      }
    }
  }
}

resource "kubernetes_service_v1" "site" {
  metadata {
    name      = local.name
    namespace = kubernetes_namespace_v1.site.metadata[0].name
    labels    = local.labels
  }

  spec {
    type     = "ClusterIP"
    selector = local.selector

    port {
      name        = "http"
      port        = local.port
      target_port = "http"
    }
  }
}
