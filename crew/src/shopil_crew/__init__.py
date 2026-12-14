"""ShopIL Assignment 2. Keep local evidence off telemetry endpoints."""

import os

os.environ["CREWAI_DISABLE_TELEMETRY"] = "true"
os.environ["OTEL_SDK_DISABLED"] = "true"
os.environ["GRADIO_ANALYTICS_ENABLED"] = "False"
