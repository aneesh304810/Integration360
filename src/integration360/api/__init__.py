from fastapi import APIRouter

from . import admin_router, channel_routers, collect_router, controls_router, datapoint_router, estate_router, files_router, exception_router, health_router, ingest_router, lineage_router, listener_router, process_router

api = APIRouter(prefix="/integration360")
for r in (estate_router.router, channel_routers.router, process_router.router, exception_router.router, ingest_router.router, listener_router.router, lineage_router.router, health_router.router, admin_router.router, collect_router.router, files_router.router, datapoint_router.router, controls_router.router):
    api.include_router(r)

# the HEC-compatible collector path lives at the root as well, exactly where a forwarder expects it
hec = APIRouter()
hec.add_api_route("/services/collector/event", listener_router.hec, methods=["POST"], include_in_schema=False)
hec.add_api_route("/services/collector", listener_router.hec, methods=["POST"], include_in_schema=False)
hec.add_api_route("/services/collector/ack", listener_router.hec_ack, methods=["POST"], include_in_schema=False)
hec.add_api_route("/services/collector/health", listener_router.hec_health, methods=["GET"], include_in_schema=False)

__all__ = ["api", "hec"]
