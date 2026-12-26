include "root" {
  path   = find_in_parent_folders("root.hcl")
  expose = true
}

terraform {
  source = "."
}

inputs = {
  env_slug  = include.root.locals.env_slug
  site_host = get_env("DAYTXT_HOST")

  # The Iroh transport relay browsers meet through, as a host name. Empty: each browser keeps to
  # itself, and nothing can be shared. It is written here and not passed in, so that no deployment
  # can drop it by forgetting it.
  relay_host = ""

  # By digest, never by tag. `x/daytxt-deploy.ts` sets it from the release it pushed.
  site_image = get_env("DAYTXT_IMAGE")
}
