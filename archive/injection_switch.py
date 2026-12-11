def set_injection_switch(profile: Profile, enabled: bool) -> dict[str, Any]:
    """Flip the runtime switch.  Turning it on never replays the backlog.

    Everything already in the inbox while injection was off has been visible on the
    dashboard and in the task file; it is marked as seen so only events that arrive
    from now on reach the agent.
    """
    skipped = 0
    if enabled:
        state = _load_json(profile.injection_state_file, {"seen": []})
        seen = list(state.get("seen", []))
        seen_set = set(seen)
        for fingerprint, _event in inbox_rows(profile):
            if fingerprint not in seen_set:
                seen.append(fingerprint)
                seen_set.add(fingerprint)
                skipped += 1
        _write_private(profile.injection_state_file, {"seen": seen[-profile.keep_fingerprints :]})
    _write_private(
        profile.injection_override_file,
        {
            "enabled": enabled,
            "changed_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        },
    )
    return {
        "enabled": enabled,
        "configured": profile.injection_configured,
        "backlog_skipped": skipped,
    }
