// Run bake from kv_semantics/ci. Only the final SDK leaves BuildKit.
variable "IMAGE" {
  default = "kv-ceph-sdk:local-arm64"
}

target "toolchain" {
  context = "ceph-arm64"
}

target "sdk" {
  context = "ceph"
  contexts = {
    ceph-toolchain = "target:toolchain"
  }
  args = {
    SOURCE = "ceph-toolchain"
  }
  tags = [IMAGE]
}
