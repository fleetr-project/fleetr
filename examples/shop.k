# Two Deployments; apply with `fleetr ctl apply -f examples/shop.k -D env=prod`.
# The schemas (Deployment, Container, Probe, ...) come from the generated fleetr.k
# (fleetr-schema) and are in scope without an import. Every top-level object with
# a `kind` (or list of them) is applied; names starting with `_` are private.
# Not in the schema yet (later phases): volumes, rollout analysis, scale-to-zero.
# Both Deployments set hostNetwork for now: api reaches db by name over the
# host network until Services and cluster DNS land (fleetr#121/#122,
# docs/networking.md); that is the honest interim state, not the target.
# The oci-layout: paths below are placeholders for layouts you place on the
# agent host; for a published image that needs no local files, see
# examples/real-image.k and docs/images.md.

_env = option("env") or "dev"

_db_labels = {app = "db"}

db = Deployment {
    metadata.name = "db"
    spec = {
        replicas = 1
        selector = _db_labels
        template = {
            labels = _db_labels
            spec.hostNetwork = True
            spec.containers = [Container {
                name = "db"
                image = "oci-layout:/var/lib/fleetr/images/db"
                resources = {cpuMillis = 500, memoryBytes = 512 * 1024 * 1024}
                readiness = {tcp.port = 5432}
            }]
        }
    }
}

_api_labels = {app = "api"}

api = Deployment {
    metadata = {
        name = "api"
        # Start only after db is Ready; unknown names and cycles are rejected.
        dependsOn = [{kind = "Deployment", name = db.metadata.name, condition = "Ready"}]
    }
    spec = {
        replicas = 3 if _env == "prod" else 1
        selector = _api_labels
        template = {
            labels = _api_labels
            spec.hostNetwork = True
            spec.containers = [Container {
                name = "api"
                image = "oci-layout:/var/lib/fleetr/images/api"
                env = {DB_URL = "tcp://${db.metadata.name}:5432"}
                resources = {cpuMillis = 250, memoryBytes = 256 * 1024 * 1024}
                readiness = {http = {path = "/healthz", port = 8080}}
            }]
        }
    }
}
