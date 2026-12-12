from typing import Any, Tuple, Callable, Dict
from random import randint

from aios.hooks.types.scheduler import (
    # AgentSubmitDeclaration,
    # FactoryParams,
    # LLMParams,
    SchedulerParams,
    # LLMRequestQueue,
    # QueueGetMessage,
    # QueueAddMessage,
    # QueueCheckEmpty,
)

from aios.hooks.types.llm import LLMRequestQueue
from aios.hooks.types.memory import MemoryRequestQueue
from aios.hooks.types.storage import StorageRequestQueue
from aios.hooks.types.tool import ToolRequestQueue

from contextlib import contextmanager

from aios.hooks.utils.validate import validate
from aios.hooks.stores import queue as QueueStore, processes as ProcessStore
from aios.scheduler.fifo_scheduler import FIFOScheduler
from aios.scheduler.rr_scheduler import RRScheduler
from aios.scheduler.mlfq_scheduler import MLFQScheduler


@validate(SchedulerParams)
def useFIFOScheduler(
    params: SchedulerParams,
):
    """
    Initialize and return a scheduler with start and stop functions.

    Args:
        params (SchedulerParams): Parameters required for the scheduler.

    """
    if params.get_llm_syscall is None:
        from aios.hooks.stores._global import global_llm_req_queue_get_message
        params.get_llm_syscall = global_llm_req_queue_get_message
        
    if params.get_memory_syscall is None:
        from aios.hooks.stores._global import global_memory_req_queue_get_message
        params.get_memory_syscall = global_memory_req_queue_get_message
        
    if params.get_storage_syscall is None:
        from aios.hooks.stores._global import global_storage_req_queue_get_message
        params.get_storage_syscall = global_storage_req_queue_get_message
        
    if params.get_tool_syscall is None:
        from aios.hooks.stores._global import global_tool_req_queue_get_message
        params.get_tool_syscall = global_tool_req_queue_get_message
    
    # if params.llm_request_queue is None:
    #     params.llm_request_queue = LLMRequestQueue
        
    # if params.memory_request_queue is None:
    #     params.memory_request_queue = MemoryRequestQueue
        
    # if params.storage_request_queue is None:
    #     params.storage_request_queue = StorageRequestQueue
        
    # if params.tool_request_queue is None:
    #     params.tool_request_queue = ToolRequestQueue
    
    scheduler = FIFOScheduler(**params.model_dump())

    # Function to start the scheduler
    def startScheduler():
        scheduler.start()

    # Function to stop the scheduler
    def stopScheduler():
        scheduler.stop()

    return startScheduler, stopScheduler


@contextmanager
@validate(SchedulerParams)
def fifo_scheduler(params: SchedulerParams):
    """
    A context manager that starts and stops a FIFO scheduler.

    Args:
        params (SchedulerParams): The parameters for the scheduler.
    """
    # if params.get_llm_syscall is None:
    #     from aios.hooks.stores._global import global_llm_req_queue_get_message
    #     params.get_llm_syscall = global_llm_req_queue_get_message

    # if params.get_memory_syscall is None:
    #     from aios.hooks.stores._global import global_memory_req_queue_get_message
    #     params.get_memory_syscall = global_memory_req_queue_get_message
    
    # if params.get_storage_syscall is None:
    #     from aios.hooks.stores._global import global_storage_req_queue_get_message
    #     params.get_storage_syscall = global_storage_req_queue_get_message
        
    # if params.get_tool_syscall is None:
    #     from aios.hooks.stores._global import global_tool_req_queue_get_message
    #     params.get_tool_syscall = global_tool_req_queue_get_message
    
    if params.llm_request_queue is None:
        params.llm_request_queue = LLMRequestQueue
        
    if params.memory_request_queue is None:
        params.memory_request_queue = MemoryRequestQueue
        
    if params.storage_request_queue is None:
        params.storage_request_queue = StorageRequestQueue
        
    if params.tool_request_queue is None:
        params.tool_request_queue = ToolRequestQueue
    
    scheduler = FIFOScheduler(**params.model_dump())

    scheduler.start()
    yield
    scheduler.stop()

@validate(SchedulerParams)
def fifo_scheduler_nonblock(params: SchedulerParams):
    """
    A context manager that starts and stops a FIFO scheduler.

    Args:
        params (SchedulerParams): The parameters for the scheduler.
    """
    if params.get_llm_syscall is None:
        from aios.hooks.stores._global import global_llm_req_queue_get_message
        params.get_llm_syscall = global_llm_req_queue_get_message

    if params.get_memory_syscall is None:
        from aios.hooks.stores._global import global_memory_req_queue_get_message
        params.get_memory_syscall = global_memory_req_queue_get_message
    
    if params.get_storage_syscall is None:
        from aios.hooks.stores._global import global_storage_req_queue_get_message
        params.get_storage_syscall = global_storage_req_queue_get_message
        
    if params.get_tool_syscall is None:
        from aios.hooks.stores._global import global_tool_req_queue_get_message
        params.get_tool_syscall = global_tool_req_queue_get_message
    
    # if params.llm_request_queue is None:
    #     params.llm_request_queue = LLMRequestQueue
        
    # if params.memory_request_queue is None:
    #     params.memory_request_queue = MemoryRequestQueue
        
    # if params.storage_request_queue is None:
    #     params.storage_request_queue = StorageRequestQueue
        
    # if params.tool_request_queue is None:
    #     params.tool_request_queue = ToolRequestQueue
    
    scheduler = FIFOScheduler(**params.model_dump())

    return scheduler

@validate(SchedulerParams)
def rr_scheduler_nonblock(params: SchedulerParams):
    """
    A context manager that starts and stops a FIFO scheduler.

    Args:
        params (SchedulerParams): The parameters for the scheduler.
    """
    if params.get_llm_syscall is None:
        from aios.hooks.stores._global import global_llm_req_queue_get_message
        params.get_llm_syscall = global_llm_req_queue_get_message

    if params.get_memory_syscall is None:
        from aios.hooks.stores._global import global_memory_req_queue_get_message
        params.get_memory_syscall = global_memory_req_queue_get_message
    
    if params.get_storage_syscall is None:
        from aios.hooks.stores._global import global_storage_req_queue_get_message
        params.get_storage_syscall = global_storage_req_queue_get_message
        
    if params.get_tool_syscall is None:
        from aios.hooks.stores._global import global_tool_req_queue_get_message
        params.get_tool_syscall = global_tool_req_queue_get_message
    
    # if params.llm_request_queue is None:
    #     params.llm_request_queue = LLMRequestQueue
        
    # if params.memory_request_queue is None:
    #     params.memory_request_queue = MemoryRequestQueue
        
    # if params.storage_request_queue is None:
    #     params.storage_request_queue = StorageRequestQueue
        
    # if params.tool_request_queue is None:
    #     params.tool_request_queue = ToolRequestQueue
    
    scheduler = RRScheduler(**params.model_dump())

    return scheduler

@validate(SchedulerParams)
def mlfq_scheduler_nonblock(params: SchedulerParams):
    """
    返回一个多级反馈队列（MLFQ）调度器实例（不启动）。

    调度策略：交互/批量/长任务三级队列 + 时间片降级 + 老化提升 +
    长任务保留份额，详见 aios/scheduler/mlfq_scheduler.py。
    """
    if params.get_llm_syscall is None:
        from aios.hooks.stores._global import global_llm_req_queue_get_message
        params.get_llm_syscall = global_llm_req_queue_get_message

    if params.get_memory_syscall is None:
        from aios.hooks.stores._global import global_memory_req_queue_get_message
        params.get_memory_syscall = global_memory_req_queue_get_message

    if params.get_storage_syscall is None:
        from aios.hooks.stores._global import global_storage_req_queue_get_message
        params.get_storage_syscall = global_storage_req_queue_get_message

    if params.get_tool_syscall is None:
        from aios.hooks.stores._global import global_tool_req_queue_get_message
        params.get_tool_syscall = global_tool_req_queue_get_message

    scheduler = MLFQScheduler(**params.model_dump())
    return scheduler


@contextmanager
@validate(SchedulerParams)
def mlfq_scheduler(params: SchedulerParams):
    """上下文管理器形式的 MLFQ 调度器。"""
    if params.get_llm_syscall is None:
        from aios.hooks.stores._global import global_llm_req_queue_get_message
        params.get_llm_syscall = global_llm_req_queue_get_message

    if params.get_memory_syscall is None:
        from aios.hooks.stores._global import global_memory_req_queue_get_message
        params.get_memory_syscall = global_memory_req_queue_get_message

    if params.get_storage_syscall is None:
        from aios.hooks.stores._global import global_storage_req_queue_get_message
        params.get_storage_syscall = global_storage_req_queue_get_message

    if params.get_tool_syscall is None:
        from aios.hooks.stores._global import global_tool_req_queue_get_message
        params.get_tool_syscall = global_tool_req_queue_get_message

    scheduler = MLFQScheduler(**params.model_dump())
    scheduler.start()
    try:
        yield scheduler
    finally:
        scheduler.stop()
