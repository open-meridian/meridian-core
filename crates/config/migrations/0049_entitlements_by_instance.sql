-- One plugin's entitlement changes, found by its instance (M5 5.1; v32 item
-- 3, B2 part 3). What a plugin may see of the owner map is read with the map
-- each time it is asked, and 0016's index leads with the dataset, so one
-- plugin's changes were found by reading every plugin's. Apart from 0048,
-- which the stores' tests apply with the ownership record alone.
--
-- Additive: an index an older release neither reads nor needs.

CREATE INDEX config_dataset_entitlement_change_by_instance
    ON config_dataset_entitlement_change (instance, dataset, change_id);
