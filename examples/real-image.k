# A Deployment that runs a real, published registry image end to end.
#
# Apply it against a cluster whose agent runs `--runtime oci` on Linux as
# root (see docs/images.md for the exact commands):
#
#   fleetr ctl apply -f examples/real-image.k --reason "real image example"
#   fleetr ctl get pod        # web-0 reaches Running
#   fleetr ctl logs web-0     # nginx startup output, pulled on first start
#
# The image is a registry reference, so the agent pulls it through its
# content-addressed cache (`<state-dir>/.image-cache/`) and runs the image
# config's Entrypoint/Cmd — no `command` is set here on purpose. The same
# manifest also applies against `fleetr dev --with-agent`, where the fake
# runtime reaches Running as bookkeeping only and pulls nothing.
#
# There is deliberately no readiness probe: probes dial the Pod IP
# (docs/networking.md), so a `tcp.port = 80` probe would test this
# container on a real agent -- but against `fleetr dev --with-agent`
# nothing actually listens, and the Pod would never become Ready.
#
# Pin a digest (`docker.io/library/nginx@sha256:<digest>`) instead of a tag
# when the exact image bytes matter; tags can move between pulls under the
# `always` pull policy (docs/images.md).

_labels = {app = "web"}

web = Deployment {
    metadata.name = "web"
    spec = {
        replicas = 1
        selector = _labels
        template = {
            labels = _labels
            spec.containers = [Container {
                name = "web"
                image = "docker.io/library/nginx:1.27"
                resources = {cpuMillis = 250, memoryBytes = 256 * 1024 * 1024}
            }]
        }
    }
}
