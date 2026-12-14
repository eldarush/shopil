"""A fresh sequential Crew per attempt. Never treat crew.raw as the plan."""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from crewai import Agent, BaseLLM, Crew, Process, Task
from pydantic import PrivateAttr

from .models import AnalystReport, DecisionPlan, Evaluation
from .provider import MODEL, generate

ROLES = ("Analyst", "Actor", "Critic")
OUTPUTS = (AnalystReport, DecisionPlan, Evaluation)
GOALS = (
    "Read the frozen metrics and product history. Identify findings and limits.",
    "Propose up to three justified Hebrew actions for this scope. Do not execute them.",
    "Independently check the proposed plan against source records. Explain your verdict.",
)


@dataclass(frozen=True)
class Attempt:
    report: AnalystReport
    plan: DecisionPlan
    evaluation: Evaluation


def output(task, expected):
    result = getattr(task.output, "pydantic", None)
    if not isinstance(result, expected):
        raise TypeError(f"missing typed {expected.__name__}")
    return result


def infer(task, context):
    prompt = task.description + "\n" + "\n".join(o.model_dump_json() for o in context)
    schema = task.output_pydantic.model_json_schema()
    # Ollama's grammar expects anchored patterns. Validate Hebrew in Pydantic.
    if task.output_pydantic is DecisionPlan:
        schema["properties"]["summary"].pop("pattern")
        for field in ("action", "rationale", "missing_information"):
            schema["$defs"]["Recommendation"]["properties"][field].pop("pattern")
        schema["properties"]["recommendations"]["maxItems"] = 1
    return task.output_pydantic.model_validate(
        generate(prompt + "\nKeep it brief. Use one recommendation.", schema)
    )


class LocalModel(BaseLLM):
    """Structured Ollama transport. Pass actual context task results without string parsing."""

    _infer: Callable = PrivateAttr()
    _used: bool = PrivateAttr(default=False)

    def __init__(self, fn):
        super().__init__(model=MODEL, temperature=0)
        self._infer = fn

    def call(self, messages: Any, *args, from_task=None, **kwargs):
        if self._used or from_task is None:
            raise RuntimeError("one model call per task")
        self._used = True
        context = [output(t, t.output_pydantic) for t in from_task.context]
        answer = self._infer(from_task, context)
        if type(answer) is not from_task.output_pydantic:
            raise ValueError("invalid task result")
        return "Final Answer: " + answer.model_dump_json()


def kickoff(request: str, *, predict=infer, tools=None, trace=None) -> Attempt:
    tasks = []
    agents = []
    for role, goal, schema in zip(ROLES, GOALS, OUTPUTS, strict=True):
        agent = Agent(
            role=role,
            goal=goal,
            backstory="ShopIL operations team",
            llm=LocalModel(predict),
            tools=(tools or {}).get(role, []),
            allow_delegation=False,
            max_iter=1,
            max_retry_limit=0,
            respect_context_window=False,
        )
        task = Task(
            description=goal + "\n" + request,
            agent=agent,
            name=role,
            context=tasks.copy(),
            expected_output=schema.__name__ + " as JSON",
            output_pydantic=schema,
        )
        tasks.append(task)
        agents.append(agent)
    crew = Crew(
        agents=agents,
        tasks=tasks,
        process=Process.sequential,
        memory=False,
        cache=False,
        verbose=False,
        tracing=False,
    )
    result = crew.kickoff()
    if len(result.tasks_output) != 3:
        raise ValueError("incomplete sequence")
    parsed = []
    for task, expected, actual in zip(tasks, OUTPUTS, result.tasks_output, strict=True):
        value = output(task, expected)
        if actual.pydantic != value:
            raise ValueError("unexpected task order")
        parsed.append(value)
        if trace is not None:
            trace.append(
                {
                    "task": task.name,
                    "context": [t.name for t in task.context],
                    "model": MODEL,
                    "output": value.model_dump(),
                }
            )
    return Attempt(*parsed)
