use super::*;

#[test]
fn a_page_shown_again_keeps_what_was_chosen() {
    // Re-rendered after a failed test, every select used to fall back to its
    // first option: correcting a typo and testing again quietly switched a
    // firm that chose LDAP to an account held here, and an external database
    // to one started in the cluster.
    let fields: Fields = [
        ("backend".to_string(), "ldap".to_string()),
        ("db_route".to_string(), "brought".to_string()),
        ("ldap_start_tls".to_string(), "on".to_string()),
    ]
    .into_iter()
    .collect();

    let page = open_page(
        &fields,
        &[(Step::Database, "a finding".to_string())],
        "",
        "",
    );

    assert!(page.contains("<option value=\"ldap\" selected>"), "{page}");
    assert!(
        !page.contains("<option value=\"local\" selected>"),
        "{page}"
    );
    assert!(
        page.contains("<option value=\"brought\" selected>"),
        "{page}"
    );
    assert!(
        page.contains("name=\"ldap_start_tls\" value=\"on\" checked"),
        "{page}"
    );
}

#[test]
fn the_page_asks_three_ways_and_names_nothing_the_firm_did_not_choose() {
    let page = open_page(&Fields::default(), &[], "", "");
    for option in ["local", "ldap", "oidc"] {
        assert!(
            page.contains(&format!("<option value=\"{option}\"")),
            "{option}"
        );
    }
    for field in [
        "ldap_start_tls",
        "ldap_user_filter",
        "oidc_trusted_audiences",
        "admin_family_name",
    ] {
        assert!(
            page.contains(&format!("name=\"{field}\"")),
            "{field} is read and never asked for"
        );
    }
    let lower = page.to_lowercase();
    assert!(
        !lower.contains("zitadel") && !lower.contains("bundled"),
        "{page}"
    );
}

/// Every field the form has had, by name: what `meridian up --params` and
/// the runners read it by. Hidden by a choice is still in the form.
const EVERY_FIELD: [&str; 25] = [
    "db_route",
    "db_host",
    "db_port",
    "db_name",
    "db_sslmode",
    "db_serving_role",
    "db_serving_password",
    "db_migrating_role",
    "db_migrating_password",
    "backend",
    "admin_login",
    "admin_email",
    "admin_given_name",
    "admin_family_name",
    "admin_password",
    "ldap_servers",
    "ldap_start_tls",
    "ldap_base_dn",
    "ldap_bind_dn",
    "ldap_bind_password",
    "ldap_user_filter",
    "oidc_issuer",
    "oidc_client_id",
    "oidc_client_secret",
    "oidc_groups_claim",
];

#[test]
fn a_first_visit_starts_a_trial_and_every_field_stays_in_the_form() {
    let page = open_page(&Fields::default(), &[], "", "");
    // Ruling 9: the database started in the cluster, and an account here.
    assert!(
        page.contains("<option value=\"brought\" selected>"),
        "{page}"
    );
    assert!(page.contains("<option value=\"local\" selected>"), "{page}");
    for field in
        EVERY_FIELD
            .iter()
            .chain(&["oidc_trusted_audiences", "admin_group", "dashboard_url"])
    {
        assert!(page.contains(&format!("name=\"{field}\"")), "{field}");
    }
    // Without the script, the steps' navigation is not offered.
    assert!(page.contains("<nav class=\"steps\" hidden>"), "{page}");
}

#[test]
fn the_accounts_password_is_given_and_the_same_twice_before_anything_is_sealed() {
    let fields = |pairs: &[(&str, &str)]| -> Fields {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    };
    let local = [("backend", "local"), ("admin_login", "ada")];

    let none = account_findings(&fields(&[
        local[0],
        local[1],
        ("admin_password", ""),
        ("admin_password_again", ""),
    ]));
    assert_eq!(none.len(), 1, "{none:?}");
    assert_eq!(none[0].0, Step::SigningIn);
    assert!(none[0].1.contains("type a password"));

    let differ = account_findings(&fields(&[
        local[0],
        local[1],
        ("admin_password", "correct horse battery"),
        ("admin_password_again", "correct horse batery"),
    ]));
    assert_eq!(differ.len(), 1, "{differ:?}");
    assert!(differ[0].1.contains("differ"));

    let same = account_findings(&fields(&[
        local[0],
        local[1],
        ("admin_password", "correct horse battery"),
        ("admin_password_again", "correct horse battery"),
    ]));
    assert!(same.is_empty(), "{same:?}");

    // Answered from a file, it is posted once, and the service holds the rest.
    let once = account_findings(&fields(&[
        local[0],
        local[1],
        ("admin_password", "correct horse battery"),
    ]));
    assert!(once.is_empty(), "{once:?}");
    // Not the local route: nothing of the account's is asked.
    assert!(account_findings(&fields(&[("backend", "ldap")])).is_empty());
}

#[test]
fn the_accounts_password_is_asked_twice_with_its_length_and_every_password_can_be_shown() {
    let page = open_page(&Fields::default(), &[], "", "");
    for name in ["admin_password", "admin_password_again"] {
        let at = page.find(&format!("name=\"{name}\"")).unwrap();
        let end = at + page[at..].find('>').unwrap();
        assert!(
            page[at..end].contains(&format!("minlength=\"{ACCOUNT_PASSWORD_MIN}\"")),
            "{name}"
        );
    }
    let passwords = page.matches("type=\"password\"").count();
    let shows = page.matches("data-reveal hidden>Show</button>").count();
    assert_eq!(passwords, shows, "every password field has its Show button");
    assert!(passwords >= 6, "{passwords}");
}

#[test]
fn a_password_manager_is_offered_the_administrators_login_and_nothing_else() {
    let page = open_page(&Fields::default(), &[], "", "");
    let input = |name: &str| -> String {
        let at = page
            .find(&format!("name=\"{name}\""))
            .unwrap_or_else(|| panic!("{name} is on the page"));
        let start = page[..at].rfind("<input").unwrap();
        let end = at + page[at..].find('>').unwrap();
        page[start..=end].to_string()
    };
    assert!(input("admin_login").contains("autocomplete=\"username\""));
    assert!(input("admin_password").contains("autocomplete=\"new-password\""));
    for somebody_elses in [
        "db_serving_password",
        "db_migrating_password",
        "ldap_bind_password",
        "oidc_client_secret",
    ] {
        let field = input(somebody_elses);
        assert!(
            field.contains("autocomplete=\"off\""),
            "{somebody_elses}: {field}"
        );
    }
}

#[test]
fn a_finding_is_shown_once_at_its_own_step_and_the_way_back_to_it_at_the_review() {
    let findings = [
        (Step::Database, "no host for the database".to_string()),
        (Step::Database, "no host for the database".to_string()),
        (Step::Address, "no address for the dashboard".to_string()),
    ];
    let page = open_page(&Fields::default(), &findings, "", "");
    let at = |id: &str| {
        let open = page
            .find(&format!("<section class=\"step\" id=\"{id}\">"))
            .unwrap();
        let close = open + page[open..].find("</section>").unwrap();
        &page[open..close]
    };
    assert!(
        at("database").contains("<li>no host for the database</li>"),
        "{page}"
    );
    assert_eq!(page.matches("<li>no host for the database</li>").count(), 1);
    assert!(at("address").contains("<li>no address for the dashboard</li>"));
    assert!(!at("signing-in").contains("<li>"));
    // What reads the page reads a finding as a bare `<li>`, and nothing else
    // is one.
    assert_eq!(page.matches("<li>").count(), 2, "{page}");
    let review = at("apply");
    assert!(
        review.contains("data-go=\"database\">Database</a>"),
        "{review}"
    );
    assert!(
        review.contains("data-go=\"address\">Address</a>"),
        "{review}"
    );
    assert!(!review.contains("class=\"passed\""));
}

#[test]
fn a_test_that_passes_says_so_where_it_is_applied() {
    let page = open_page(
        &Fields::default(),
        &[],
        "Everything answered so far passes.",
        "",
    );
    assert!(page.contains("<p class=\"passed\">Everything answered so far passes.</p>"));
    assert!(!page.contains("<li>"));
}

#[test]
fn the_local_account_is_the_administrator_even_before_its_login_is_typed() {
    // An empty login on the local route used to fall through to the
    // directory group, and the wizard said the *group* was empty to somebody
    // who had been told to leave it so.
    let fields: Fields = [
        ("backend".to_string(), "local".to_string()),
        ("admin_login".to_string(), "  ".to_string()),
        ("admin_group".to_string(), "".to_string()),
    ]
    .into_iter()
    .collect();
    assert_eq!(
        administrator(&fields).named,
        Some(Named::LocalAccountLogin(String::new()))
    );
    let fields: Fields = [
        ("backend".to_string(), "ldap".to_string()),
        ("admin_group".to_string(), "meridian-admins".to_string()),
    ]
    .into_iter()
    .collect();
    assert_eq!(
        administrator(&fields).named,
        Some(Named::DirectoryGroup("meridian-admins".into()))
    );
}

#[test]
fn the_ingress_address_is_offered_and_what_was_sent_is_kept() {
    // Offered on a first visit: the chart's Ingress knows the name.
    let page = open_page(&Fields::default(), &[], "", "https://meridian.firm.example");
    assert!(
        page.contains("name=\"dashboard_url\" value=\"https://meridian.firm.example\""),
        "{page}"
    );
    // After a test, what the person sent stands, even an empty field.
    let fields: Fields = [("dashboard_url".to_string(), String::new())]
        .into_iter()
        .collect();
    let page = open_page(&fields, &[], "", "https://meridian.firm.example");
    assert!(page.contains("name=\"dashboard_url\" value=\"\""), "{page}");
}
