# DESIGN DRAFT: not evaluated by real KCL yet. Unit literals (500m, Mi) and f.* names
# are placeholders until fleetr-schema generates the real schema (see docs/PLAN.md).
import fleetr as f

_env = option("env") or "dev"   # `fleetr apply -D env=prod`

db = f.Deployment {
    name = "db"
    replicas = 1
    container = f.Container {
        image = "registry.example/db:1.4"
        resources = f.Resources {cpu = 500m, memory = 512Mi}
        volumes = [f.VolumeMount {claim = "db-data", mount = "/var/lib/db"}]
        readiness = f.TcpProbe {port = 5432}
    }
}

api = f.Deployment {
    name = "api"
    replicas = 3 if _env == "prod" else 1
    # Start only after db is Ready; unknown names and cycles are rejected before apply.
    dependsOn = [f.ready(db)]
    container = f.Container {
        image = "registry.example/api:2.0"
        resources = f.Resources {cpu = 250m, memory = 256Mi}
        env = {DB_URL = "tcp://${db.name}:5432"}
        readiness = f.HttpProbe {path = "/healthz", port = 8080}
    }
    rollout = f.Rolling {
        maxUnavailable = 1
        # Roll back automatically on degradation (Phase 2).
        analysis = f.Analysis {
            window = "5m"
            abortIf = [
                f.errorRate("api") > 0.02
                f.p99LatencyMs("api") > 300
            ]
        }
    }
    scaleToZero = f.ScaleToZero {idleAfter = "10m"}   # 0 after 10 idle minutes, starts on request (Phase 2)
}

manifest = f.Manifest {items = [db, api]}
