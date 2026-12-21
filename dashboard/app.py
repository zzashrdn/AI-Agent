
from flask import Flask, render_template, request, abort
from dotenv import load_dotenv

load_dotenv(".env", override=True)

from monitor import store
from dashboard.live import get_live_status

app = Flask(__name__)


@app.route("/")
def index():
    incidents = store.recent(n=10000)
    live = get_live_status()

    # Dashboard statistics
    stats = {
        "total": len(incidents),
        "recovered": sum(
            i["outcome"] == "recovered" for i in incidents
        ),
        "escalated": sum(
            i["outcome"] == "escalated" for i in incidents
        ),
        "retry_failed": sum(
            i["outcome"] == "retry_failed" for i in incidents
        ),
        "pending": sum(
            i["action"] == "pending_approval" for i in incidents
        )
    }

    # Available pipelines
    pipelines = sorted({
        i["dag_id"] for i in incidents
    })

    # Dashboard filters
    selected_pipeline = request.args.get("pipeline", "")
    selected_status = request.args.get("status", "")

    filtered = incidents

    if selected_pipeline:
        filtered = [
            i for i in filtered
            if i["dag_id"] == selected_pipeline
        ]

    if selected_status:
        filtered = [
            i for i in filtered
            if i["outcome"] == selected_status
        ]

    return render_template(
        "index.html",
        stats=stats,
        incidents=filtered,
        pipelines=pipelines,
        selected_pipeline=selected_pipeline,
        selected_status=selected_status,
        live=live
    )


@app.route("/incident/<int:incident_id>")
def incident_detail(incident_id):
    incident = store.get(incident_id)

    if incident is None:
        abort(404)

    return render_template(
        "incident.html",
        incident=incident
    )


if __name__ == "__main__":
    app.run(
        host="0.0.0.0",
        port=5000,
        debug=False
    )
