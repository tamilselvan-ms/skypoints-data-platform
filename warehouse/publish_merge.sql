merge into {target} t using ({source}) s on t.{key} = s.{key}
when matched then update set {assignments}, updated_at = current_timestamp
when not matched then insert ({columns}) values ({values});
