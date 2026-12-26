# Two Services behind one Ingress (fleetr#123, docs/networking.md "Ingress").
#
# Apply it against a cluster whose agent runs `--runtime oci` on Linux as
# root (see docs/images.md), then route by host and path through the
# agent's Ingress listener (default port 8080, `--ingress-port`):
#
#   fleetr ctl apply -f examples/ingress.k --reason "ingress example"
#   fleetr ctl get pod        # web-0 and api-0 reach Running
#   fleetr ctl get svc        # both Services get a cluster IP
#   fleetr ctl get ing        # the Ingress
#   curl -H 'Host: shop.example.com' http://127.0.0.1:8080/
#       # the web Service answers (nginx welcome page)
#   curl -H 'Host: shop.example.com' http://127.0.0.1:8080/api/
#       # the api Service answers: its nginx has no /api/, so this is the
#       # backend's own 404 page -- proof the request was routed there
#   curl -H 'Host: other.example.com' http://127.0.0.1:8080/
#       # no rule matches: the Ingress itself answers a plain-text 404
#
# Kill the api Pod (or scale its Deployment to 0) and the /api/ request
# answers a plain-text 503 until an endpoint is ready again on that Node;
# it never hangs. Routing is same-Node only in this phase: a Service
# whose ready endpoints are all on other Nodes answers 503 here.
#
# Both Deployments run the same published nginx image (pulled through the
# agent's image cache, as in examples/real-image.k); point the api
# Deployment at a real API image and /api/ serves it. For HTTPS, start
# the agent with a certificate for the host (PEM files on the agent
# host, fleetr#135) and curl the TLS port instead; plain HTTP keeps
# serving alongside:
#
#   fleetr agent ... --ingress-tls-cert shop.example.com=shop.crt,shop.key
#   curl --resolve shop.example.com:8443:127.0.0.1 https://shop.example.com:8443/

_web_labels = {app = "web"}
_api_labels = {app = "api"}

web = Deployment {
    metadata.name = "web"
    spec = {
        replicas = 1
        selector = _web_labels
        template = {
            labels = _web_labels
            spec.containers = [Container {
                name = "web"
                image = "docker.io/library/nginx:1.27"
                resources = {cpuMillis = 250, memoryBytes = 256 * 1024 * 1024}
                readiness = {tcp.port = 80}
            }]
        }
    }
}

api = Deployment {
    metadata.name = "api"
    spec = {
        replicas = 1
        selector = _api_labels
        template = {
            labels = _api_labels
            spec.containers = [Container {
                name = "api"
                image = "docker.io/library/nginx:1.27"
                resources = {cpuMillis = 250, memoryBytes = 256 * 1024 * 1024}
                readiness = {tcp.port = 80}
            }]
        }
    }
}

web_svc = Service {
    metadata.name = "web"
    spec = {
        selector = _web_labels
        ports = [{name = "http", port = 80, targetPort = 80}]
    }
}

api_svc = Service {
    metadata.name = "api"
    spec = {
        selector = _api_labels
        ports = [{name = "http", port = 80, targetPort = 80}]
    }
}

shop = Ingress {
    metadata.name = "shop"
    spec.rules = [
        {host = "shop.example.com", path = "/", backendService = "web", backendPort = 80},
        {host = "shop.example.com", path = "/api", backendService = "api", backendPort = 80},
    ]
}
