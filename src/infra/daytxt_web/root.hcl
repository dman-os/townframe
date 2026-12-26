# Terragrunt root for the daytxt web app, in the shape of www.operator.dog's. It is apart from
# `src/infra/root.hcl`, which is the daybook backend's and needs that project's Infisical login.
#
# Run it through `x/daytxt-deploy.ts`, which sets every variable read here. Credentials stay out of
# the tree: it points KUBE_CONFIG_PATH, which both the state backend and the provider read, at a file
# it removes when it ends.

locals {
  env_slug = get_env("DAYTXT_ENV")
}

remote_state {
  backend = "kubernetes"
  generate = {
    path      = "backend.tf"
    if_exists = "overwrite"
  }
  config = {
    secret_suffix = "daytxt-web-${basename(path_relative_to_include())}-${local.env_slug}"
    namespace     = "terraform-state"
  }
}
