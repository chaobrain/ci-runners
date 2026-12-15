"""Read and update the real POSIX ACLs of service-managed files and directories.

The caller serializes changes in the managed space and supplies trusted POSIX
identities.  This module never switches identity or invokes administrative tools.
"""
from __future__ import annotations

import stat
from pathlib import Path

try:
    import posix1e
except ImportError:
    posix1e = None


_READ, _WRITE, _EXECUTE = 4, 2, 1
_ALL = _READ | _WRITE | _EXECUTE
_OWNER = ("user_obj", None)
_GROUP = ("group_obj", None)
_MASK = ("mask", None)
_OTHER = ("other", None)
_ORDER = {tag: index for index, tag in enumerate(
    ("user_obj", "user", "group_obj", "group", "mask", "other")
)}


def _require_acl():
    if posix1e is None:
        raise RuntimeError("pylibacl (posix1e) is required for real ACL operations")
    return posix1e


def _checked_path(path):
    target = Path(path).absolute()
    if ".." in target.parts:
        raise ValueError("ACL paths must not contain parent traversal")
    for parent in reversed(target.parents):
        if not stat.S_ISDIR(parent.lstat().st_mode):
            raise ValueError(f"ACL ancestor is not a real directory: {parent}")
    information = target.lstat()
    if not (stat.S_ISDIR(information.st_mode) or stat.S_ISREG(information.st_mode)):
        raise ValueError(f"ACL target is not a regular file or directory: {target}")
    return target, information


def _read_entries(path, *, default=False):
    module = _require_acl()
    acl = module.ACL(**{"filedef" if default else "file": str(path)})
    tags = {
        module.ACL_USER_OBJ: "user_obj", module.ACL_USER: "user",
        module.ACL_GROUP_OBJ: "group_obj", module.ACL_GROUP: "group",
        module.ACL_MASK: "mask", module.ACL_OTHER: "other",
    }
    result = {}
    for entry in acl:
        tag = tags[entry.tag_type]
        identifier = entry.qualifier if tag in ("user", "group") else None
        permissions = entry.permset
        bits = sum(bit for bit, flag in (
            (_READ, module.ACL_READ), (_WRITE, module.ACL_WRITE),
            (_EXECUTE, module.ACL_EXECUTE),
        ) if permissions.test(flag))
        result[tag, identifier] = bits
    return result


def _ordered_entries(entries):
    return sorted(entries.items(), key=lambda pair: (_ORDER[pair[0][0]], pair[0][1] or 0))


def _permission_text(bits):
    return "".join(letter if bits & bit else "-" for letter, bit in (
        ("r", _READ), ("w", _WRITE), ("x", _EXECUTE)
    ))


def _snapshot(entries):
    return [
        {"tag": tag, "id": identifier, "permissions": _permission_text(bits)}
        for (tag, identifier), bits in _ordered_entries(entries)
    ]


def _write_entries(path, entries, *, default=False):
    module = _require_acl()
    # Numeric qualifiers avoid dependence on the server's account names.
    tag_text = {"user_obj": "user", "group_obj": "group"}
    lines = [
        f"{tag_text.get(tag, tag)}:{identifier if identifier is not None else ''}:{_permission_text(bits)}"
        for (tag, identifier), bits in _ordered_entries(entries)
    ]
    if default and not entries:
        module.delete_default(str(path))
    else:
        acl = module.ACL(text="\n".join(lines))
        if not acl.valid():
            raise ValueError("invalid POSIX ACL")
        acl.applyto(str(path), module.ACL_TYPE_DEFAULT if default else module.ACL_TYPE_ACCESS)
    if _read_entries(path, default=default) != entries:
        raise OSError(f"ACL verification failed: {path}")


def ACL_Get(path):
    """Return the actual ownership and complete access/default ACL entries."""
    target, information = _checked_path(path)
    is_directory = stat.S_ISDIR(information.st_mode)
    return {
        "owner_uid": information.st_uid,
        "owner_gid": information.st_gid,
        "access_acl": _snapshot(_read_entries(target)),
        "default_acl": _snapshot(_read_entries(target, default=True)) if is_directory else [],
    }


def ACL_SetPublic(path, *, traverse_only=False):
    """Initialize a new, trusted directory with public POSIX ACLs.

    A traversal-only parent receives search access without changing its
    default ACL. The caller must restrict this operation to newly created
    directories; it intentionally replaces the full access ACL.
    """
    target, information = _checked_path(path)
    if not stat.S_ISDIR(information.st_mode):
        raise ValueError("public ACL initialization requires a directory")
    public = _EXECUTE if traverse_only else _ALL
    entries = {_OWNER: _ALL, _GROUP: public, _OTHER: public}
    if not traverse_only:
        _write_entries(target, entries, default=True)
    _write_entries(target, entries)


def _allows(entries, information, uid, groups, requested):
    if uid == information.st_uid:
        return entries[_OWNER] & requested == requested

    mask = entries.get(_MASK, _ALL)
    named_user = ("user", uid)
    if named_user in entries:
        return entries[named_user] & mask & requested == requested

    matching_groups = [bits for (tag, identifier), bits in entries.items()
                       if tag == "group" and identifier in groups]
    if information.st_gid in groups:
        matching_groups.append(entries[_GROUP])
    if matching_groups:
        return any(bits & mask & requested == requested for bits in matching_groups)
    return entries[_OTHER] & requested == requested


def ACL_Check(path, uid, gid, groups=(), access="read", *, ancestors=True):
    """Evaluate ACL rights for an identity, including search on ancestor directories.

    The result represents discretionary ACL rights, not elevated OS capabilities.
    It does not grant privileges or substitute the service's identity when reading.
    """
    if access not in ("read", "traverse"):
        raise ValueError("unsupported ACL access")
    memberships = {gid, *groups}
    try:
        target, information = _checked_path(path)
        directory = stat.S_ISDIR(information.st_mode)
        if access == "traverse" and not directory:
            return False
        requested = _EXECUTE if access == "traverse" else _READ | (_EXECUTE if directory else 0)
        if ancestors:
            for parent in target.parents:
                if not _allows(_read_entries(parent), parent.lstat(), uid, memberships, _EXECUTE):
                    return False
        return _allows(_read_entries(target), information, uid, memberships, requested)
    except (FileNotFoundError, NotADirectoryError, PermissionError, ValueError):
        return False


def _grant_named(entries, key, bits, *, merge=False):
    result = entries.copy()
    old_mask = result.get(_MASK, result[_GROUP])
    # Expanding the common mask must not expose previously masked bits in
    # other entries. Preserve their effective access, not latent privileges.
    new_mask = old_mask | bits
    newly_unmasked = new_mask & ~old_mask
    for other_key, other_bits in result.items():
        if other_key != key and other_key[0] in ("user", "group", "group_obj"):
            result[other_key] = other_bits & ~newly_unmasked
    old_bits = result.get(key, 0)
    result[key] = old_bits | bits if merge else bits
    result[_MASK] = new_mask
    return result


def _revoke_named(entries, key, *, traverse=False, preserve_empty=False):
    result = entries.copy()
    if key in result:
        if traverse:
            remaining = result[key] & ~_EXECUTE
            if remaining or preserve_empty:
                result[key] = remaining
                return result
        del result[key]
    # Keep an existing mask so that remaining entries retain effective access.
    return result


def _subject_key(subject_type, subject_id):
    if subject_type not in ("user", "group") or type(subject_id) is not int or subject_id < 0:
        raise ValueError("ACL subject must be a user or group with a numeric ID")
    return subject_type, subject_id


def _objects(path, recursive):
    target, _ = _checked_path(path)
    pending = [target]
    while pending:
        item = pending.pop()
        information = item.lstat()
        directory = stat.S_ISDIR(information.st_mode)
        if not (directory or stat.S_ISREG(information.st_mode)):
            raise ValueError(f"ACL target is not a regular file or directory: {item}")
        yield item, information
        if recursive and directory:
            pending.extend(sorted(item.iterdir(), reverse=True))


def ACL_Grant(path, subject_type, subject_id, access="read", recursive=True):
    """Set a named read ACL, or add a search-only bit on a single ancestor."""
    key = _subject_key(subject_type, subject_id)
    if access not in ("read", "traverse"):
        raise ValueError("unsupported grant access")
    traverse = access == "traverse"
    for item, information in _objects(path, recursive and not traverse):
        directory = stat.S_ISDIR(information.st_mode)
        if traverse and not directory:
            raise ValueError("traverse grants require a directory")
        bits = _EXECUTE if traverse else _READ | (_EXECUTE if directory else 0)
        entries = _read_entries(item)
        # A named entry cannot override the owner's ACL. Keep service owner
        # rights intact; a grant must not make the service read-only.
        if key == ("user", information.st_uid) and entries[_OWNER] & bits != bits:
            raise PermissionError("owner's base ACL lacks the requested access")
        changed = _grant_named(entries, key, bits, merge=traverse)
        if changed != entries:
            _write_entries(item, changed)
        if directory and not traverse:
            defaults = _read_entries(item, default=True)
            if not defaults:
                defaults = {
                    _OWNER: entries[_OWNER],
                    _GROUP: entries[_GROUP] & entries.get(_MASK, _ALL),
                    _OTHER: entries[_OTHER],
                }
            _write_entries(item, _grant_named(defaults, key, bits), default=True)


def ACL_Revoke(path, subject_type, subject_id, recursive=True, *, access="read", preserve_empty=False):
    """Remove a named read ACL, or only the derived ancestor search bit."""
    key = _subject_key(subject_type, subject_id)
    if access not in ("read", "traverse"):
        raise ValueError("unsupported revoke access")
    traverse = access == "traverse"
    for item, information in _objects(path, recursive and not traverse):
        directory = stat.S_ISDIR(information.st_mode)
        if traverse and not directory:
            raise ValueError("traverse revocation requires a directory")
        entries = _read_entries(item)
        changed = _revoke_named(entries, key, traverse=traverse, preserve_empty=preserve_empty)
        if changed != entries:
            _write_entries(item, changed)
        if directory and not traverse:
            defaults = _read_entries(item, default=True)
            changed = _revoke_named(defaults, key)
            if changed != defaults:
                _write_entries(item, changed, default=True)


def ACL_Expose(stage_path, parent_path):
    """Restore a completed, initially private staging directory's inherited ACL."""
    stage, stage_info = _checked_path(stage_path)
    parent, parent_info = _checked_path(parent_path)
    if stage.parent != parent or not (
        stat.S_ISDIR(stage_info.st_mode) and stat.S_ISDIR(parent_info.st_mode)
    ):
        raise ValueError("staging directory must be a direct child of its target parent")
    defaults = _read_entries(parent, default=True)
    if _read_entries(stage, default=True) != defaults:
        raise OSError("staging directory has not inherited the target default ACL")
    _write_entries(stage, defaults or {_OWNER: _ALL, _GROUP: 0, _OTHER: 0})
