"""What a restarted container last said, read as the check reads it."""

from rollout import *  # noqa: F401,F403  (the helpers under test, by the names rollout.py gives them)


def a_restarted_containers_last_words_are_read_at_the_check(holds):
    """An in-place upgrade's "no container restarted" (PR CI 51298530781:
    the instrument and street stores' upgraded pods restarted once, and the
    rollback after replaced both before any log was kept): each restarted
    container is named, and what it said before it restarted is read then,
    by `kubectl logs --previous`."""
    def pod(name, restarts, init=0):
        return {"metadata": {"name": name},
                "status": {"initContainerStatuses": [{"name": "wait", "restartCount": init}],
                           "containerStatuses": [{"name": "store", "restartCount": restarts}]}}
    found = restarted([pod("street-new", 1), pod("lake-new", 0), pod("instrument-new", 2, init=1), {
        "metadata": {"name": "pending"}, "status": {}}])
    holds(found == [("instrument-new", "store", 2), ("instrument-new", "wait", 1), ("street-new", "store", 1)], True,
          f"each restarted container, an init container too, and no other ({found})")
    asked = []

    class Answered:
        def __init__(self, stdout, stderr=""):
            self.stdout, self.stderr, self.returncode = stdout, stderr, 0 if stdout else 1

    def logs(args, **_):
        asked.append(args)
        if "instrument-new" in args:
            return Answered("", "Error from server (BadRequest): previous terminated container not found")
        return Answered("\n".join(f"line {n}" for n in range(3))
                        + "\n\x1b[31mERROR\x1b[0m stepping down: this member no longer writes\n")
    said = last_words("ns", found[1:], run=logs)
    holds(asked == [["kubectl", "--namespace", "ns", "logs", name, "-c", container, "--previous", "--timestamps",
                     "--tail=40"] for name, container in (("instrument-new", "wait"), ("street-new", "store"))], True,
          f"the container before this one is asked, of each restarted container alone ({asked})")
    holds(said[-1] == "street-new/store: ERROR stepping down: this member no longer writes" and len(said) == 5, True,
          f"its last lines kept under its name, the colours gone ({said})")
    holds(said[0].startswith("instrument-new/wait: nothing read: ") and "not found" in said[0], True,
          f"one whose words are gone is said so ({said[0]})")
    holds(last_words("ns", [], run=logs) == [] and len(asked) == 2, True, "nothing restarted: nothing asked")
