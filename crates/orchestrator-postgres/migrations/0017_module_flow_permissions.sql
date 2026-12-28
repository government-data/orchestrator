-- What a person must hold to see a module's folder or flow (quality decision
-- 0118, "Permissions"): an action of the declaring module on one of its
-- resources (`quality:ViewSources` on `source/erp`; a resource ending in
-- `/*` means every resource of that kind). Given by the module with its
-- declaration and checked by the orchestrator against the core's IAM. Both
-- NULL: whoever sees flows sees it, as before.
ALTER TABLE folders ADD COLUMN permission_action TEXT
    CHECK (length(permission_action) BETWEEN 1 AND 128);
ALTER TABLE folders ADD COLUMN permission_resource TEXT
    CHECK (length(permission_resource) BETWEEN 1 AND 300);
ALTER TABLE folders ADD CONSTRAINT folders_permission_both
    CHECK ((permission_action IS NULL) = (permission_resource IS NULL));

ALTER TABLE flows ADD COLUMN permission_action TEXT
    CHECK (length(permission_action) BETWEEN 1 AND 128);
ALTER TABLE flows ADD COLUMN permission_resource TEXT
    CHECK (length(permission_resource) BETWEEN 1 AND 300);
ALTER TABLE flows ADD CONSTRAINT flows_permission_both
    CHECK ((permission_action IS NULL) = (permission_resource IS NULL));
