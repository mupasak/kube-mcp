from starlette.middleware.cors import CORSMiddleware
from fastmcp import FastMCP
from fastapi import FastAPI

from app.routers import resources
# from app.routers.deployment import list_pods

app = FastAPI(
    title="Kubernetes MCP API",
    description="API to interact with Kubernetes cluster and list pods",
    version="1.0.0",
)

# Add security scheme to OpenAPI
app.openapi_schema = None

# CORS
allow_origins = ["*"]

app.add_middleware(
    CORSMiddleware,
    allow_origins=allow_origins,
    allow_methods=["GET", "POST", "PUT", "DELETE", "PATCH"],  # Allowed HTTP methods
)

app.include_router(resources.router)

mcp_app = FastMCP.from_fastapi(app=app, name="Kubernetes MCP API").http_app(path='/', transport="streamable-http")

#Parent app that owns the lifespan
combined_app = FastAPI(lifespan=mcp_app.lifespan)

# Mount MCP under /mcp_app  → Streamable HTTP endpoint available at /mcp_app/
combined_app.mount("/mcp_app", mcp_app)
# Mount the original API at root
combined_app.include_router(resources.router)

# combined_app = FastAPI(
#     title="Kubernetes API with MCP",
#     routes=[
#         *mcp_app.routes,  # MCP routes
#         *app.routes,      # Original API routes
#     ],
#     lifespan=mcp_app.lifespan,
# )

# print("Pods in the cluster:")
# print("-------------------")
# print(f"Total pods found: {len(pod_names)}")
# print(f"pods: {pod_names}")
# print("-------------------")
# for name in pod_names:
#     print(name)