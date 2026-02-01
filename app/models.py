from pydantic import BaseModel, Field
from typing import List, Optional, Dict, Any


class TaskRequest(BaseModel):
    task: str = Field(..., min_length=3)


class TaskResponse(BaseModel):
    job_id: str


class StreamEvent(BaseModel):
    job_id: str
    type: str
    agent: Optional[str] = None
    step_index: Optional[int] = None
    data: Dict[str, Any]


class JobState(BaseModel):
    job_id: str
    task: str
    steps: List[str]
    status: str
    current_step: int
    outputs: List[Dict[str, Any]]
