"""Compatibility shim for the unmodified DyCause dependency stack."""

try:
    import scipy.misc
    from scipy.special import comb, factorial, logsumexp

    if not hasattr(scipy.misc, "factorial"):
        scipy.misc.factorial = factorial
    if not hasattr(scipy.misc, "logsumexp"):
        scipy.misc.logsumexp = logsumexp
    if not hasattr(scipy.misc, "comb"):
        scipy.misc.comb = comb
except Exception:
    # The original import path will report the underlying dependency error.
    pass
