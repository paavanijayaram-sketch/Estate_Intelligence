"""
Estate Intelligence - Flask Application Entry Point
Spark RDD-Based Clustering Analysis System for Real Estate.
"""
import os
from flask import Flask, redirect, render_template

from backend.pipeline import pipeline
from backend.routes.api_routes import api_bp
from backend.spark_engine import spark_engine


def create_app(auto_start_pipeline: bool = True) -> Flask:
    app = Flask(
        __name__,
        template_folder="frontend/templates",
        static_folder="frontend/static",
    )
    app.config["TEMPLATES_AUTO_RELOAD"] = True
    app.register_blueprint(api_bp)

    @app.route("/")
    def index():
        return render_template("index.html")

    @app.route("/property-explorer")
    def property_explorer_redirect():
        return redirect("/#market-explorer")

    @app.route("/download-report")
    def legacy_download_redirect():
        return redirect("/api/reports/download/excel")

    if auto_start_pipeline:
        spark_engine.start()
        pipeline.start_background_pipeline()

    return app


if __name__ == "__main__":
    app = create_app(auto_start_pipeline=True)
    port = int(os.environ.get("PORT", "5000"))
    # Disable Flask reloader so only one SparkContext is created per process
    app.run(host="0.0.0.0", port=port, debug=False, use_reloader=False)
