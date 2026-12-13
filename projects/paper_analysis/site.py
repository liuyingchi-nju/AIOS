from pathlib import Path

from fastapi.staticfiles import StaticFiles

from projects.paper_analysis.web_tasks import create_task_router


def mount_paper_analysis(app, execute_request, checkpoint_manager, get_components):
    app.include_router(create_task_router(execute_request, checkpoint_manager), prefix="/api")

    @app.get("/api/experiment/features")
    def experiment_features():
        components = get_components()
        scheduler = components["scheduler"]
        return {
            "rate_limit": components["llms"].rate_limiter is not None,
            "scheduler": scheduler.strategy_name,
            "checkpoint": checkpoint_manager.enabled and checkpoint_manager.store.using_redis,
            "scheduler_stats": scheduler.dump_stats() if scheduler.strategy_name == "mlfq" else None,
        }

    web_dir = Path(__file__).with_name("web")
    app.mount("/", StaticFiles(directory=web_dir, html=True), name="web")
