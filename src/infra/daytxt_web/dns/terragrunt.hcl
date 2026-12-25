include "root" {
  path = find_in_parent_folders("root.hcl")
}

terraform {
  source = "."
}

inputs = {
  site_host = get_env("DAYTXT_HOST")
  edge_ipv4 = get_env("DAYTXT_EDGE_IPV4")
}
