"""Capacity boundary search shared by replay sweep commands."""

def bracket(trial, limit=None):
    """Double to the first failure, then bisect to adjacent sizes."""
    passing, failing, size = 0, None, 1
    while True:
        verdict = trial(size)
        if verdict is None:
            break
        if verdict:
            passing = size
        else:
            failing = size
        if failing is None:
            if passing == limit:
                break
            size = 2 * passing if limit is None else min(limit, 2 * passing)
        elif failing == passing + 1:
            break
        else:
            size = (passing + failing) // 2
    return {"largest_passing": passing, "smallest_failing": failing}
