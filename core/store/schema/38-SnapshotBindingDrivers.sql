-- Migration 37 removed `Driver` from stored bindings; Session snapshots keep
-- copies of their capability bindings, which lose it the same way.
UPDATE Sessions SET Snapshot = json_set(Snapshot, '$.CapabilityBindings', (
    SELECT json_group_object(key, json_remove(value, '$.Binding.Driver'))
    FROM json_each(Sessions.Snapshot, '$.CapabilityBindings')))
WHERE EXISTS (
    SELECT 1 FROM json_each(Sessions.Snapshot, '$.CapabilityBindings')
    WHERE json_type(value, '$.Binding.Driver') IS NOT NULL);
