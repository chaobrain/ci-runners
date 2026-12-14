"""Check that Slurm enforces the authenticated user's GPU allowance."""

import re


def Quota_ConfigArgs():
    return ("scontrol", "show", "config")


def Quota_AssociationArgs(account, cluster):
    if not _quota_name(account) or not _quota_name(cluster):
        raise ValueError("Slurm GPU quota account or cluster name is invalid")
    return (
        "sacctmgr", "--noheader", "--parsable2", "show", "association", "where",
        f"cluster={cluster}", f"account={account}",
        "format=Account%128,User%128,Partition%128,GrpTRES%4096",
    )


def Quota_VerifyConfig(output, *, models=()):
    keys = {"clustername", "accountingstoragetype", "accountingstorageenforce", "accountingstoragetres"}
    config = {}
    for line in output.splitlines():
        key, separator, value = line.partition("=")
        key = key.strip().casefold()
        if separator and key in keys:
            if key in config:
                raise ValueError("Slurm GPU quota configuration is ambiguous")
            config[key] = value.strip()
    flags = {flag.strip().casefold() for flag in config.get("accountingstorageenforce", "").split(",")}
    cluster = config.get("clustername")
    if (not _quota_name(cluster)
            or config.get("accountingstoragetype", "").casefold() != "accounting_storage/slurmdbd"
            or not flags.intersection({"limits", "safe", "all"})):
        raise ValueError("Slurm GPU quota requires SlurmDBD with AccountingStorageEnforce=limits")
    tracked = {name.strip().casefold() for name in config.get("accountingstoragetres", "").split(",")}
    expected = {"gres/gpu", *(f"gres/gpu:{name.casefold()}" for name in models)}
    if not expected <= tracked:
        raise ValueError("Slurm GPU accounting does not track the required GPU types")
    return cluster


def Quota_VerifyAssociation(output, account, total, models):
    """Compare the account-wide aggregate and typed GPU limits with permission."""
    account_limits = []
    for line in output.splitlines():
        if not line.strip():
            continue
        values = [field.strip() for field in line.split("|")]
        if len(values) != 4:
            raise ValueError("Slurm GPU quota association response is malformed")
        name, user, partition, tres = values
        if name.casefold() == account.casefold() and not user and not partition:
            account_limits.append(tres)
    if len(account_limits) != 1:
        raise ValueError("Slurm GPU quota requires one account-level association")

    limits = {}
    for entry in account_limits[0].split(","):
        resource, separator, count = entry.partition("=")
        resource = resource.strip().casefold()
        if resource != "gres/gpu" and not resource.startswith("gres/gpu:"):
            continue
        if not separator or not re.fullmatch(r"[0-9]+", count.strip()) or resource in limits:
            raise ValueError("Slurm GPU quota association response is malformed")
        limits[resource] = int(count)
    expected = {"gres/gpu": total, **{f"gres/gpu:{name.casefold()}": limit for name, limit in models.items()}}
    if limits != expected:
        raise ValueError("Slurm account GPU limits do not match the compute permission")


def _quota_name(value):
    return (isinstance(value, str) and value not in {".", ".."}
            and re.fullmatch(r"[A-Za-z0-9_.-]+", value) is not None)
