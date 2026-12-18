
const API_ERROR_REASONS = {
    'failed_to_parse_json':       'Definitions file could not be parsed. Make sure it is valid JSON.',
    'unsupported_file_extension': '{filename}Only .json files are accepted for definitions import.',
};

function format_error_response(response, reason) {
    var template = API_ERROR_REASONS[reason];
    if (typeof(template) != 'string') {
        return reason;
    }
    return template.replace(/\{(\w+)\}/g, function(_, key) {
        var val = response[key];
        return val !== undefined ? val + ': ' : '';
    });
}

$(document).ready(function() {
  setup_oauth_events_if_required();
  var url_string = window.location.href;
  var url = new URL(url_string);
  var error = url.searchParams.get('error');
  if (error) {
    // A failed IDP-initiated login returns here with an error. Drop the
    // pending state markers to avoid a confusing redirect the next successful login.
    clear_pref("oauth-idp-pending");
    clear_pref("oauth-return-to");
    if (oauth.enabled) {
      renderWarningMessageInLoginStatus(oauth, fmt_escape_html(error));
    }
  } else {
    if (oauth.enabled) {
      startWithOAuthLogin(oauth);
    } else {
      startWithLoginPage();
      }
  }
});

function startWithLoginPage() {
  replace_content('outer', format('login', {}));
  start_app_login();
}
function removeDuplicates(array){
  let output = []
  for(let item of array) {
    if(!output.includes(item)) {
      output.push(item)
    }
  }
  return output
}


function startWithOAuthLogin (oauth) {
  if (!oauth.logged_in) {
    hasAnyResourceServerReady(oauth, (oauth, escaped_warnings) => {  render_login_oauth(oauth, escaped_warnings); start_app_login(); })
  } else {
    start_app_login()
  }
}
function render_login_oauth(oauth, escaped_messages) {
  let formatData = {};
  formatData.escaped_warnings = [];
  formatData.notAuthorized = false;
  formatData.resource_servers = oauth.resource_servers;
  formatData.declared_resource_servers_count = oauth.declared_resource_servers_count;
  formatData.oauth_disable_basic_auth = oauth.oauth_disable_basic_auth;
  formatData.strict_auth_mechanism = oauth.strict_auth_mechanism || null;
  formatData.preferred_auth_mechanism = oauth.preferred_auth_mechanism || null;

  if (Array.isArray(escaped_messages)) {
    formatData.escaped_warnings = escaped_messages
  } else if (typeof escaped_messages == "string") {
    formatData.escaped_warnings = [escaped_messages]
    formatData.notAuthorized = escaped_messages == "Not authorized"
  }
  replace_content('outer', format('login_oauth', formatData))

  setup_visibility()
  $('#login').off('click', 'div.section h2, div.section-hidden h2');
  $('#login').on('click', 'div.section h2, div.section-hidden h2', function() {
          toggle_visibility($(this));
      });
}
function renderWarningMessageInLoginStatus(oauth, message) {
  render_login_oauth(oauth, message)
}

function dispatcher_add(fun) {
    dispatcher_modules.push(fun);
}

function dispatcher() {
    this.setTitle('RabbitMQ: ');
    for (var i in dispatcher_modules) {
        try {
            dispatcher_modules[i](this);
        } catch (e) {
            console.error('Could not add the routes of a management UI extension', e);
        }
    }
}

function start_app_login () {
  app = new Application(function () {
    this.get('/', function () {})
    this.get('#/', function () {})
    if (!oauth.enabled || !oauth.oauth_disable_basic_auth) {
      this.put('#/login', function() {
        login(this.params['username'], this.params['password']);
      });
    }
  })

  if (!has_auth_credentials() || !check_login()) {
    app.run();
  }
}


function check_login () {
  user = JSON.parse(sync_get('/whoami'));
  if (user == false || user.error) {
    clear_auth();
    if (oauth.enabled) {
      renderWarningMessageInLoginStatus(oauth, 'Not authorized');
    } else {
      replace_content('login-status', '<p>Login failed</p>');
    }
    return false;
  }

  return load_init_data_and_ui(user);
}

// Sent with the Authorization header, so it must run after the credentials
// have been set.
function load_init_data() {
  var raw = sync_get('/init');
  if (!raw) {
      console.error("Failed to load /api/init");
      if (oauth.enabled) {
          renderWarningMessageInLoginStatus(oauth, 'Could not load the management UI');
      } else {
          replace_content('login-status', '<p>Could not load the management UI</p>');
      }
      return false;
  }
  var data = JSON.parse(raw);
  window.app_settings = data.settings;
  window.app_vhosts = data.vhosts;
  window.app_nodes = data.nodes || undefined;
  return true;
}

function do_login(username, password) {
    var result = null;
    $.ajax({
        async: false,
        type: 'POST',
        url: 'api/login',
        data: {username: username, password: password},
        success: function(resp) { result = resp; },
        error: function(xhr) {
            try { result = JSON.parse(xhr.responseText); } catch(e) {}
            if (!result) result = {error: 'login_failed', reason: 'Login failed'};
        }
    });
    return result;
}

function login(username, password) {
  var result = do_login(username, password);
  if (!result || result.error) {
    replace_content('login-status', '<p>Login failed</p>');
    if (result && result.reason && typeof result.reason === 'string') {
      show_popup('warn', fmt_escape_html(result.reason));
    }
    return false;
  }
  user = result.user;
  clear_local_pref(SESSION_EXPIRY);
  var scheme = result.token.type === 'bearer' ? 'Bearer' : 'Basic';
  set_auth(scheme, result.token.value);

  return load_init_data_and_ui(user);
}

function load_init_data_and_ui(user) {
  if (!load_init_data()) {
    return false;
  }
  load_ui(user);
  return true;
}

function load_ui(user) {
  set_session_expiry_if_required(user.login_session_timeout);
  check_version();
  hide_popup_warn();

  var settings = window.app_settings;

  replace_content('outer', format('layout', {}));

  ui_data_model.vhosts = window.app_vhosts;
  ac.update(user, ui_data_model);

  if (window.app_nodes !== undefined) {
      ui_data_model.nodes = window.app_nodes;
  }

  display.update(settings, ui_data_model);

  setup_global_vars(settings);

  setup_constant_events();
  update_vhosts();
  update_interval();
  setup_extensions(function onCompleted() {
    console.info("All extensions have been loaded. Starting application ..");
    start_app();
  });
}


function start_app() {
    if (app !== undefined) {
        app.unload();
    }
    var url = this.location.toString();
    var hash = this.location.hash;
    var pathname = this.location.pathname;

    var return_to = '#/';
    if (get_pref("oauth-idp-pending")) {
        clear_pref("oauth-idp-pending");
        return_to = get_pref("oauth-return-to") || '#/';
        clear_pref("oauth-return-to");
    }

    if (url.indexOf('#') == -1) {
        this.location = url + return_to;
    } else if (hash.indexOf('#token_type') != - 1 && pathname == '/') {
        // This is equivalent to previous `if` clause when uaa authorisation is used.
        // Tokens are passed in the url hash, so the url always contains a #.
        // We need to check the current path is `/` and token is present,
        // so we can redirect to `/#/`
        this.location = url.replace(/#token_type.+/gi, return_to);
    }

    app = new Application(dispatcher);
    app.run();
}

function setup_constant_events() {
    $('#update-every').on('change', function() {
            var interval = $(this).val();
            store_pref('interval', interval);
            if (interval == '')
                interval = null;
            else
                interval = parseInt(interval);
            set_timer_interval(interval);
        });
    $('#show-vhost').on('change', function() {
            current_vhost = $(this).val();
            store_pref('vhost', current_vhost);
            if (current_reqs && Object.keys(current_reqs).length > 0) {
                update();
            }
            notifyOnVhostChange(current_vhost);
        });
    if (!vhosts_interesting) {
        $('#vhost-form').hide();
    }
    setup_form_events();
}

function setup_form_events() {
    // Only the page size input is restricted to digits.
    // The name filter input, which shares the pagination_class_input class,
    // should not be affected by this validation, otherwise the filter input
    // will break with legitimate non-numerical inputs.
    $(document).on('keypress', '.pagination_class_pagesize_input', function(e) {
        return isNumberKey(e);
    });
    $(document).on('click', '#ff-enable-all-button', function() {
        enable_all_stable_feature_flags(this);
    });
    $(document).on('change', '[data-flag-name]', function() {
        handle_feature_flag(this, $(this).data('flagName'));
    });
}

function setup_oauth_events_if_required() {
    if (!oauth.enabled) {
        return;
    }
    $(document).on('click', '[data-oauth-action="login"]', function() {
        oauth_initiateLogin($(this).data('resourceId'));
    });
    $(document).on('click', '[data-oauth-action="logout"]', function() {
        oauth_initiateLogout();
    });
    $(document).on('submit', '#oauth2-resource-form', function(e) {
        e.preventDefault();
        oauth_initiateLogin(document.getElementById('oauth2-resource').value);
    });
}

function update_vhosts() {
    if (display.vhosts) {
        $('#vhost-form').show();
        $('li#vhost').show();
    }else {
        $('#vhost-form').hide();
        $('li#vhost').hide();
    }
    var select = $('#show-vhost').get(0);
    select.options.length = ui_data_model.vhosts.length + 1;
    var index = 0;
    for (var i = 0; i < ui_data_model.vhosts.length; i++) {
        var vhost = ui_data_model.vhosts[i].name;
        select.options[i + 1] = new Option(vhost, vhost);
        if (vhost == current_vhost) index = i + 1;
    }
    select.selectedIndex = index;
    current_vhost = select.options[index].value;
    store_pref('vhost', current_vhost);
}

function setup_extensions(onCompleted) {
    var extensions = JSON.parse(sync_get('/extensions'));
    var javascript_files = [];
    for (var i in extensions) {
        var extension = extensions[i];
        if ($.isPlainObject(extension)) {
            if (extension.hasOwnProperty('javascript')) {
                // Collect JavaScript files for sequential loading
                if (Array.isArray(extension.javascript)) {
                    for (var j = 0; j < extension.javascript.length; j++) {
                        javascript_files.push(extension.javascript[j]);
                    }
                } else {
                    javascript_files.push(extension.javascript);
                }
            }
            if (extension.hasOwnProperty('css')) {
                dynamic_css_load(extension.css);
            }
        }
    }
    load_javascript_files_sequentially(javascript_files, 0, onCompleted);
}

function load_javascript_files_sequentially(files, index, onCompleted) {
    if (index >= files.length) {
        if (typeof onCompleted === 'function') {
            onCompleted();
        }
        return;
    }
    console.debug(`Loading extension ${files[index]} ...`);
    dynamic_javascript_file_load(files[index], function() {
        console.debug(`Loaded extension ${files[index]} !`);
        load_javascript_files_sequentially(files, index + 1, onCompleted);
    });
}

function dynamic_javascript_load(arrayOrString) {
    if (Array.isArray(arrayOrString)) {
        for (const file of arrayOrString) {
            dynamic_javascript_file_load(file);
        }
    }else {
        dynamic_javascript_file_load(arrayOrString);
    }
}
function dynamic_javascript_file_load(filename, callback) {
    var element = document.createElement('script');
    element.setAttribute('type', 'text/javascript');
    element.setAttribute('src', 'js/' + filename);

    // Set up callback to fire when script has loaded
    if (callback) {
        element.onload = callback;
        element.onerror = function() {
            console.error('Failed to load script: ' + filename);
            callback(); // Continue loading other scripts even if one fails
        };
    }

    document.getElementsByTagName('head')[0].appendChild(element);
    return element;
}
function dynamic_css_load(arrayOrString) {
    if (Array.isArray(arrayOrString)) {
        for (const file of arrayOrString) {
            dynamic_css_file_load(file);
        }
    }else {
        dynamic_css_file_load(arrayOrString);
    }
}
function dynamic_css_file_load(filename) {
    var element = document.createElement('link');
    element.setAttribute('rel', 'stylesheet');
    element.setAttribute('type', 'text/css');
    element.setAttribute('href', 'css/' + filename);
    document.getElementsByTagName('head')[0].appendChild(element);
    return element;
}

function update_interval() {
    var intervalStr = get_pref('interval');
    var interval;

    if (intervalStr == null)    interval = 5000;
    else if (intervalStr == '') interval = null;
    else                        interval = parseInt(intervalStr);

    if (isNaN(interval)) interval = null; // Prevent DoS if cookie malformed

    set_timer_interval(interval);

    var select = $('#update-every').get(0);
    var opts = select.options;
    for (var i = 0; i < opts.length; i++) {
        if (opts[i].value == intervalStr) {
            select.selectedIndex = i;
            break;
        }
    }
}

function go_to(url) {
    this.location = url;
}

// `sync_get` answers false for a failed request.
function go_to_first_node(prefix, suffix) {
    var nodes = JSON.parse(sync_get('/nodes') || '[]');
    if (nodes.length > 0) {
        go_to(prefix + nodes[0].name + (suffix || ''));
    } else {
        console.warn('Cannot list the nodes, so staying put');
    }
}

function go_to_home() {
    // location.href = rabbit_path_prefix() + "/"
    location.href =  "/"
  }

function set_timer_interval(interval) {
    timer_interval = interval;
    reset_timer();
}

function reset_timer() {
    if (timer != null) {
        clearInterval(timer);
    }
    if (timer_interval != null) {
        timer = setInterval(onRefresh, timer_interval);
    }
}

function onRefresh() {
    partial_update();
    notifyOnRefresh();
}

function pause_auto_refresh() {
    if (typeof globalThis.rmq_webui_auto_refresh_paused == 'undefined')
        globalThis.rmq_webui_auto_refresh_paused = 0;

    globalThis.rmq_webui_auto_refresh_paused++;
    if (timer != null) {
        clearInterval(timer);
    }
}

function resume_auto_refresh() {
    globalThis.rmq_webui_auto_refresh_paused--;
    if (globalThis.rmq_webui_auto_refresh_paused == 0) {
        reset_timer();
    }
}

function update_manual(div, query) {
    var path;
    var template;
    if (query == 'memory' || query == 'binary') {
        path = current_reqs['node']['path'] + '?' + query + '=true';
        template = query;
    }

    var data = JSON.parse(sync_get(path));

    replace_content(div, format(template, data));
    postprocess_partial();
}

function render(reqs, template, highlight) {
    var old_template = current_template;
    current_template = template;
    current_reqs = reqs;
    clear_postprocessors();
    abort_outstanding_reqs();
    current_highlight = highlight;
    if (old_template !== current_template) {
        window.scrollTo(0, 0);
    }
    update();
    notifyActivatedTab(current_highlight);
}

function abort_outstanding_reqs() {
    for (var i = 0; i < outstanding_reqs.length; i++) {
        // An aborted request is not a failure to connect.
        outstanding_reqs[i].onreadystatechange = null;
        outstanding_reqs[i].abort();
    }
    outstanding_reqs = [];
}

function reset_current_reqs() {
    current_reqs = {};
}

function update() {
    replace_content('debug', '');
    clearInterval(timer);
    with_update(function(html) {
            update_navigation();
            update_warnings();
            replace_content('main', html);
            postprocess();
            postprocess_partial();
            render_charts();
            maybe_scroll();
            reset_timer();
        });
}

function partial_update() {
    if (!$(".pagination_class").is(":focus")) {
        if ($('.updatable').length > 0) {
            if (update_counter >= 200) {
                update_counter = 0;
                full_refresh();
                return;
            }
            with_update(function(html) {
                update_counter++;
                replace_content('scratch', html);
                var befores = $('#main .updatable');
                var afters = $('#scratch .updatable');
                if (befores.length != afters.length) {
                    console.log("before/after mismatch! Doing a full reload...");
                    full_refresh();
                }
                for (var i = 0; i < befores.length; i++) {
                    $(befores[i]).empty().append($(afters[i]).contents());
                }
                replace_content('scratch', '');
                postprocess_partial();
                render_charts();
            });
        }
    }
}

function update_navigation() {
    var l1 = '';
    var l2 = '';
    var descend = null;

    for (var k in NAVIGATION) {
        var val = NAVIGATION[k];
        var path = val;
        while (!leaf(path)) {
            path = first_showable_child(path);
        }
        var selected = false;
        if (contains_current_highlight(val)) {
            selected = true;
            if (!leaf(val) && val[2] && ac.canAccessVhosts()) {
                descend = nav(val)
            }
        }
        if (show(path)) {
          if (val.length < 3 || ( val[2] && ac.canAccessVhosts() )) {
            l1 += '<li id="' + navigation_tab_id(k) + '"><a href="' + nav(path) + '"' +
                (selected ? ' class="selected"' : '') + '>' + k + '</a></li>'
          }
        }
    }

    if (descend) {
        l2 = obj_to_ul(descend);
        $('#main').addClass('with-rhs');
    }
    else {
        $('#main').removeClass('with-rhs');
    }

    replace_content('tabs', l1);
    replace_content('rhs', l2);
}

function update_warnings() {
    feature_flags = JSON.parse(sync_get('/feature-flags'));
    var needs_enabling = false;
    for (var i = 0; i < feature_flags.length; i++) {
         var feature_flag = feature_flags[i];
         if (feature_flag.state == "disabled" && feature_flag.stability != "experimental") {
             needs_enabling = true;
         }
    }
    deprecated_features = JSON.parse(sync_get('/deprecated-features/used'));
    var needs_deprecating = false;
    if (deprecated_features.length > 0) {
        needs_deprecating = true;
    }
    var l1 = '<p class="warning">';
    if (needs_enabling) {
        l1 += '<span>&#9888;</span> All stable feature flags must be enabled after completing an upgrade. <a href="https://www.rabbitmq.com/feature-flags.html">[Learn more]</a>';
    }
    if (needs_deprecating) {
        if (needs_enabling) {
            l1 += '<br/>'
        }
        l1 += '<span>&#9888;</span> Deprecated features are being used. <a href="https://www.rabbitmq.com/feature-flags.html">[Learn more]</a>'
    }
    l1 += '</p>';
    if (needs_enabling || needs_deprecating) {
      $('#main').addClass('with-warnings');
      $('#rhs').addClass('with-warnings');
      replace_content('warnings', l1);
  } else {
      $('#main').removeClass('with-warnings');
      $('#rhs').removeClass('with-warnings');
  }
}

function navigation_tab_id(value) {
    return value.toLowerCase().replaceAll(/\s/g, "-")
}

function nav(pair) {
    return pair[0];
}

function show(pair) {
    var hasUserTag = user_tags.indexOf(pair[1]) !== -1
    if (pair.length > 2 && pair[2]) {
      return hasUserTag && ac.canAccessVhosts()
    } else {
      return hasUserTag
    }
}

function leaf(pair) {
    return typeof(nav(pair)) == 'string';
}

function first_showable_child(pair) {
    var items = pair[0];
    var ks = keys(items);
    for (var i = 0; i < ks.length; i++) {
        var child = items[ks[i]];
        if (show(child)) return child;
    }
    return items[ks[0]]; // We'll end up not showing it anyway
}

function contains_current_highlight(val) {
    if (leaf(val)) {
        return current_highlight == nav(val);
    }
    else {
        var b = false;
        for (var k in val) {
            b |= contains_current_highlight(val[k]);
        }
        return b;
    }
}

function obj_to_ul(val) {
    var res = '<ul>';
    for (var k in val) {
        var obj = val[k];
        if (show(obj)) {
            res += '<li>';
            if (leaf(obj)) {
                res += '<a href="' + nav(obj) + '"' +
                    (current_highlight == nav(obj) ? ' class="selected"' : '') +
                    '>' + k + '</a>';
            }
            else {
                res += obj_to_ul(nav(obj));
            }
            res += '</li>';
        }
    }
    return res + '</ul>';
}

function full_refresh() {
    store_pref('position', x_position() + ',' + y_position());
    location.reload();
}

function maybe_scroll() {
    var pos = get_pref('position');
    if (pos) {
        clear_pref('position');
        var xy = pos.split(",");
        window.scrollTo(parseInt(xy[0]), parseInt(xy[1]));
    }
}

function x_position() {
    return window.pageXOffset ?
        window.pageXOffset :
        document.documentElement.scrollLeft ?
        document.documentElement.scrollLeft :
        document.body.scrollLeft;
}

function y_position() {
    return window.pageYOffset ?
        window.pageYOffset :
        document.documentElement.scrollTop ?
        document.documentElement.scrollTop :
        document.body.scrollTop;
}

function with_update(fun) {
    if(outstanding_reqs.length > 0){
        return false;
    }
    var model = [];
    model['extra_content'] = []; // magic key for extension point
    with_reqs(apply_state(current_reqs), model, function(json) {
            var html = format(current_template, json);
            fun(html);
            update_status('ok');
        });
    return true;
}

function apply_state(reqs) {
    var reqs2 = {};
    for (k in reqs) {
        var req = reqs[k];
        var options = {};
        if (typeof(req) == "object") {
            options = req.options;
            req = req.path;
        }
        var req2;
        if (options['vhost'] != undefined && current_vhost != '') {
            var indexPage = req.indexOf("?page=");
            if (indexPage >- 1) {
				pageUrl = req.substr(indexPage);
				req2 = req.substr(0,indexPage) + '/' + esc(current_vhost) + pageUrl;
            } else

              req2 = req + '/' + esc(current_vhost);
        }
        else {
            req2 = req;
        }
        var qs = [];
        if (options['sort'] != undefined && current_sort != null) {
            qs.push('sort=' + current_sort);
            qs.push('sort_reverse=' + current_sort_reverse);
        }
        if (options['ranges'] != undefined) {
            for (i in options['ranges']) {
                var type = options['ranges'][i];
                var range = get_pref('chart-range').split('|');
                var prefix;
                if (type.substring(0, 8) == 'lengths-') {
                    prefix = 'lengths';
                }
                else if (type.substring(0, 10) == 'msg-rates-') {
                    prefix = 'msg_rates';
                }
                else if (type.substring(0, 11) == 'data-rates-') {
                    prefix = 'data_rates';
                }
                else if (type == 'node-stats') {
                    prefix = 'node_stats';
                }
                qs.push(prefix + '_age=' + parseInt(range[0]));
                qs.push(prefix + '_incr=' + parseInt(range[1]));
            }
        }
        /* Unknown options are used as query parameters as is. */
        Object.keys(options).forEach(function (key) {
          /* Skip known keys we already handled and undefined parameters. */
          if (key == 'vhost' || key == 'sort' || key == 'ranges')
            return;
          if (!key || options[key] == undefined)
            return;

          qs.push(esc(key) + '=' + esc(options[key]));
        });
        qs = qs.join('&');
        if (qs != '')
            if (req2.indexOf("?page=") >- 1)
            qs = '&' + qs;
             else
            qs = '?' + qs;

        reqs2[k] = req2 + qs;
    }
    return reqs2;
}

function show_popup(type, text, _mode) {
    var cssClass = '.form-popup-' + type;
    function hide() {
        $(cssClass).fadeOut(100, function() {
            $(this).remove();
        });
    }
    hide();
    $('#outer').after(format('popup', {'type': type, 'text': text}));
    $(cssClass).fadeIn(100);

    var closeButtonCssClass = cssClass + ' span';
    $('div#outer,' + closeButtonCssClass).on('click', function(event) {
      if ($(event.target).eq($(closeButtonCssClass)) || !$(event.target).closest(cssClass).length) {
        $('.popup-owner').removeClass('popup-owner');
        hide();
      }
    });
}

function hide_popup_warn() {
    var cssClass = '.form-popup-warn';
    $('.popup-owner').removeClass('popup-owner');
    $(cssClass).fadeOut(100, function() {
        $(this).remove();
    });
}

function submit_import(form) {
    if (form.file.value) {
        var confirm_upload = confirm('Are you sure you want to import a definitions file? Some entities (vhosts, users, queues, etc) may be overwritten!');
        if (confirm_upload === true) {
            var file = form.file.files[0]; // FUTURE: limit upload file size (?)
            var vhost_upload = $("select[name='vhost-upload'] option:selected");
            var vhost_selected = vhost_upload.index() > 0;

            var vhost_name = null;
            if (vhost_selected) {
                vhost_name = vhost_upload.val();
            }

            var vhost_part = '';
            if (vhost_name) {
                vhost_part = '/' + esc(vhost_name);
            }

            var form_action = "/definitions" + vhost_part;
            var fd = new FormData();
            fd.append('file', file);
            with_req('POST', form_action, fd, function(resp) {
                show_popup('info', 'Your definitions were imported successfully.');
            });
        }
    }
    return false;
};

function postprocess() {
    $('form.confirm-queue').on('submit', function() {
        return confirm("Are you sure? The queue is going to be deleted. " +
                       "Messages cannot be recovered after deletion.");
        });

    $('form.confirm-purge-queue').on('submit', function() {
        return confirm("Are you sure? Messages cannot be recovered after purging.");
        });

    $('form.confirm').on('submit', function() {
            return confirm("Are you sure? This object cannot be recovered " +
                           "after deletion.");
        });

    $('form.enable-feature-flag').on('submit', function() {
                    full_refresh();
    });

    $('label').map(function() {
            if ($(this).attr('for') == '') {
                var id = 'auto-label-' + Math.floor(Math.random()*1000000000);
                var input = $(this).parents('tr').first().find('input, select');
                if (input.attr('id') == '') {
                    $(this).attr('for', id);
                    input.attr('id', id);
                }
            }
        });

    $('#download-definitions').on('click', function() {
        var filename = $('#download-filename').val()
        if (!is_valid_token(filename)) {
            show_popup('warn', 'Filename must only contain a-z A-Z 0-9 ! # $ % & \' * + - . ^ _ ` | ~ characters.')
            return
        }
        var idx = $("select[name='vhost-download'] option:selected").index()
        var vhost = ((idx <=0 ) ? "" : "/" + esc($("select[name='vhost-download'] option:selected").val()))
        var download_filename = esc(filename)
        var path = '/definitions' + vhost
        with_req('GET', path, null, function(resp) {
            if (resp.status >= 200 && resp.status <= 299) {
                var type = resp.getResponseHeader('Content-Type')
                var blob = new Blob([resp.response], { type: type })
                if (typeof window.navigator.msSaveBlob !== 'undefined') {
                    window.navigator.msSaveBlob(blob, download_filename)
                } else {
                    var URL = window.URL || window.webkitURL
                    var downloadUrl = URL.createObjectURL(blob)
                    var a = document.createElement("a")
                    if (typeof a.download === 'undefined') {
                        window.location = downloadUrl
                    } else {
                        a.href = downloadUrl
                        a.download = download_filename
                        document.body.appendChild(a)
                        a.click()
                    }
                    var cleanup = function () {
                        URL.revokeObjectURL(downloadUrl)
                        document.body.removeChild(a)
                    };
                    setTimeout(cleanup, 1000)
                }
            } else {
                // Unsuccessful status
                show_popup('warn', 'Error downloading definitions')
            }

          });

      });

    $('.update-manual').on('click', function() {
            update_manual($(this).attr('for'), $(this).attr('query'));
        });

    $(document).on('keyup', '.multifield input', function() {
            update_multifields();
        });

    $(document).on('change', '.ackmode-select', function() {
            $(this).closest('form').find('.modify-only').toggle($(this).val() == 'modify');
        });
    $(document).on('change', '.protocol-select', function() {
            var amqp = $(this).val() == 'amqp';
            var form = $(this).closest('form');
            form.find('.amqp-only').toggle(amqp);
            form.find('.amqp091-only').toggle(!amqp);
            var ackmode = form.find('select[name="ackmode"]');
            if (ackmode.length > 0) {
                var options = amqp ? ACKMODES_AMQP : ACKMODES_AMQP091;
                ackmode.empty();
                for (var i = 0; i < options.length; i++) {
                    ackmode.append($('<option>').val(options[i][0]).text(options[i][1]));
                }
                ackmode.trigger('change');
            }
        });
    $(document).on('change', '.multifield select', function() {
            update_multifields();
        });

    $('.controls-appearance').on('change', function() {
        var params = $(this).get(0).options;
        var selected = $(this).val();

        for (i = 0; i < params.length; i++) {
            var param = params[i].value;
            if (param == selected) {
                $('#' + param + '-div').slideDown(100);
            } else {
                $('#' + param + '-div').slideUp(100);
            }
        }
    });

    $('select[name="queuetype"]').on('change', function() {
        select_queue_type(this);
    });

    $('form[name="upload-definitions"]').on('submit', function(e) {
        e.preventDefault();
        submit_import(this);
    });

    $(document).on('click', '.help', function() {
      show_popup('help', HELP[$(this).attr('id')]);
    });

    $(document).on('click', '.popup-options-link', function() {
        $('.popup-owner').removeClass('popup-owner');
        $(this).addClass('popup-owner');
        var template = $(this).attr('type') + '-options';
        show_popup('options', format(template, {span: $(this)}), 'fade');
    });

    $(document).on('click', '.rate-visibility-option', function() {
        var k = $(this).attr('data-pref');
        var show = get_pref(k) !== 'true';
        store_pref(k, '' + show);
        partial_update();
    });

    $(document).on('focus', 'input, select', function() {
        update_counter = 0; // If there's interaction, reset the counter.
    });

    $('.tag-link').on('click', function() {
        $('#tags').val($(this).attr('tag'));
    });

    $('.argument-link').on('click', function() {
        var field = $(this).attr('field');
        var row = $('#' + field).find('.mf').last();
        var key = row.find('input').first();
        var value = row.find('input').last();
        var type = row.find('select').last();
        key.val($(this).attr('key'));
        value.val($(this).attr('value'));
        type.val($(this).attr('type'));
        update_multifields();
    });

    $(document).on('click', 'form.auto-submit select, form.auto-submit input', function(){
        $(this).parents('form').submit();
    });

    $('#filter').on('keyup', debounce(update_filter, 500));

    $('#filter-regex-mode').on('change', update_filter_regex_mode);

    $('#truncate').on('keyup', debounce(update_truncate, 500));

    if (! user_administrator) {
        $('.administrator-only').remove();
    }

    invokeRegisteredPostProcessors();

    update_multifields();
}

function is_valid_regexp(value) {
    try {
        var _ = new RegExp(value, 'i');
        return true;
    } catch (e) {
        return false;
    }
}

// HTTP token defined in RFC9110 5.6.2.
function is_valid_token(value) {
    return value.length > 0 && /^[a-zA-Z0-9!#$%&'*+\-.^_`|~]+$/.test(value);
}

function url_pagination_template_context(template, context, defaultPage, defaultPageSize){
    var page_number_request = fmt_page_number_request(context, defaultPage);
    var page_size = fmt_page_size_request(context, defaultPageSize);
    var name_request = stored_value_or_default(context + '_current_filter_name', "");
    var use_regex = fmt_regex_request(context, "") == "checked";
    if (use_regex) {
        // rabbitmq/rabbitmq-server#8008: if the expression cannot be compiled to a reg exp,
        // assume a regular text filter
        var valid_regexp = is_valid_regexp(name_request);
        if (!valid_regexp) {
            show_popup('warn', fmt_escape_html(`Filter expression '${name_request}' is not a valid regular expression, will perform a regular text query`));
            use_regex = false;
        }
    }
    var url = '/' + template +
        '?page=' +  page_number_request +
        '&page_size=' + page_size +
        '&name=' + esc(name_request) +
        '&use_regex=' + use_regex;
    var filter_field = stored_value_or_default(context + '_current_filter_field', "");
    if (filter_field.length > 0) {
        url += '&filter_field=' + esc(filter_field);
    }
    return url;
}

function url_pagination_template(template, defaultPage, defaultPageSize){
    return url_pagination_template_context(template, template, defaultPage, defaultPageSize);
}

function stored_page_info(template, page_start){
    var pageSize = fmt_strip_tags($('#' + template+'-pagesize').val());
    var filterName = fmt_strip_tags($('#' + template+'-name').val());
    var filterField = fmt_strip_tags($('#' + template+'-filter-field').val());

    store_pref(template + '_current_page_number', page_start);
    if (filterName != null && filterName != undefined) {
        store_pref(template + '_current_filter_name', filterName);
    }
    if (filterField != null && filterField != undefined) {
        store_pref(template + '_current_filter_field', filterField.trim());
    }
    var regex_on =  $("#" + template + "-filter-regex-mode").is(':checked');

    if (regex_on != null && regex_on != undefined) {
        store_pref(template + '_current_regex', regex_on ? "checked" : " " );
    }

    if (pageSize != null && pageSize != undefined) {
        store_pref(template + '_current_page_size', pageSize);
    }
}

function update_pages(template, page_start){
     stored_page_info(template, page_start);
     render_paginated(template);
}

function render_paginated(template) {
     switch (template) {
         case 'queues' : renderQueues(); break;
         case 'exchanges' : renderExchanges(); break;
         case 'connections' : renderConnections(); break;
         case 'channels' : renderChannels(); break;
         case 'users' : renderUsers(); break;
         default:
             renderCallback = RENDER_CALLBACKS[template];
             if (renderCallback != undefined) {
                 renderCallback();
             }
             break;
     }
}

function renderQueues() {
    ensure_queues_chart_range();
    render({'queues': {
        path: url_pagination_template('queues', 1, 100),
        options: {
            sort: true,
            vhost: true,
            pagination: true
        }
    }, 'vhosts': '/vhosts'}, 'queues', '#/queues');
}

function renderUsers() {
    render({'users': {path: url_pagination_template('users', 1, 100),
		      options: {
			  sort: true,
			  pagination: true
		      }
		     },
            'permissions': '/permissions'}, 'users', '#/users');
}

function renderExchanges() {
    render({'exchanges': {path: url_pagination_template('exchanges', 1, 100),
                          options: {sort:true, vhost:true, pagination:true}},
                         'vhosts': '/vhosts'}, 'exchanges', '#/exchanges');
}

function renderConnections() {
    render({'connections': {path:  url_pagination_template('connections', 1, 100),
                            options: {sort:true}}},
                            'connections', '#/connections');
}

function renderChannels() {
    render({'channels': {path:  url_pagination_template('channels', 1, 100),
                        options: {sort:true}}},
                        'channels', '#/channels');
}

function update_pages_from_ui(sender) {
    var val = $(sender).val();
    var raw = !!$(sender).attr('data-page-start') ? $(sender).attr('data-page-start') : val;
    var s   = fmt_escape_html(fmt_strip_tags(raw));
    update_pages(current_template, s);
}

function postprocess_partial() {
    $('.pagination_class_input').on('keypress', function(e) {
        if (e.keyCode == 13) {
            update_pages_from_ui(this);
        }
    });

    $('.pagination_class_checkbox').on('click', function(e) {
        update_pages_from_ui(this);
    });

    $('.pagination_class_select').on('change', function(e) {
        update_pages_from_ui(this);
    });

    setup_visibility();

    $('#main').off('click', 'div.section h2, div.section-hidden h2');
    $('#main').on('click', 'div.section h2, div.section-hidden h2', function() {
            toggle_visibility($(this));
        });

    $('.sort').on('click', function() {
            var sort = $(this).attr('sort');
            if (current_sort == sort) {
                current_sort_reverse = ! current_sort_reverse;
            }
            else {
                current_sort = sort;
                current_sort_reverse = false;
            }
            update();
        });

    // TODO remove this hack when we get rid of "updatable"
    if ($('#filter-warning-show').length > 0) {
        $('#filter-truncate').addClass('filter-warning');
    }
    else {
        $('#filter-truncate').removeClass('filter-warning');
    }

    feature_flags_refresh();
}

function update_multifields() {
    $('div.multifield').each(function(index) {
        update_multifield($(this), true);
    });
}

function update_multifield(multifield, dict) {
    var largest_id = 0;
    var empty_found = false;
    var name = multifield.attr('id');
    var keys = multifield.attr('data-keys');
    var type_inputs = $('#' + name + ' *[name$="_mftype"]');
    type_inputs.each(function(index) {
        var re = new RegExp(name + '_([0-9]*)_mftype');
        var match = $(this).attr('name').match(re);
        if (!match) return;
        var id = parseInt(match[1]);
        largest_id = Math.max(id, largest_id);
        var prefix = name + '_' + id;
        var type = $(this).val();
        var input = $('#' + prefix + '_mfvalue');
        if (type == 'list') {
            if (input.length == 1) {
                input.replaceWith('<div class="multifield-sub" id="' + prefix +
                                  '"></div>');
            }
            update_multifield($('#' + prefix), false);
        }
        else {
            if (input.length == 1) {
                var key = dict ? $('#' + prefix + '_mfkey').val() : '';
                var value = input.val();
                if (key == '' && value == '') {
                    if (index == type_inputs.length - 1) {
                        empty_found = true;
                    }
                    else {
                        $(this).parents('.mf').first().remove();
                    }
                }
            }
            else {
                $('#' + prefix).replaceWith(multifield_input(prefix, 'value',
                                                             'text'));
            }
        }
    });
    if (!empty_found) {
        var prefix = name + '_' + (largest_id + 1);
        var t = multifield.hasClass('string-only') ? 'hidden' : 'select';
        var val_type = multifield_input(prefix, 'value', 'text') + ' ' +
            multifield_input(prefix, 'type', t);

        if (dict) {
            var key_input = keys ? multifield_input(prefix, 'key', 'keys', keys.split(','))
                                 : multifield_input(prefix, 'key', 'text');
            multifield.append('<table class="mf"><tr><td>' +
                              key_input +
                              '</td><td class="equals"> = </td><td>' +
                              val_type + '</td></tr></table>');
        }
        else {
            multifield.append('<div class="mf">' + val_type + '</div>');
        }
    }
    if (keys) {
        update_multifield_keys(multifield);
    }
}

function update_multifield_keys(multifield) {
    var selects = multifield.find('select[name$="_mfkey"]');
    var used = selects.map(function() { return $(this).val(); }).get();
    selects.each(function() {
        var selected = $(this).val();
        $(this).find('option').each(function() {
            $(this).prop('disabled', $(this).val() != '' && $(this).val() != selected &&
                         used.indexOf($(this).val()) != -1);
        });
        var hint = AMQP_PROPERTY_HINTS[selected] || '';
        $(this).closest('tr').find('input[name$="_mfvalue"]').attr('placeholder', hint);
    });
}

var AMQP_PROPERTY_HINTS = {
    'absolute_expiry_time': 'milliseconds since the epoch',
    'creation_time': 'milliseconds since the epoch',
    'group_sequence': 'integer'
};

function multifield_input(prefix, suffix, type, keys) {
    if (type == 'hidden' ) {
        return '<input type="hidden" id="' + prefix + '_mf' + suffix +
            '" name="' + prefix + '_mf' + suffix + '" value="string"/>';
    }
    else if (type == 'text' ) {
        return '<input type="text" id="' + prefix + '_mf' + suffix +
            '" name="' + prefix + '_mf' + suffix + '" value=""/>';
    }
    else if (type == 'keys' ) {
        var options = '<option value=""></option>';
        for (var i = 0; i < keys.length; i++) {
            options += '<option value="' + keys[i] + '">' + keys[i] + '</option>';
        }
        return '<select class="mf-key" id="' + prefix + '_mf' + suffix + '" name="' + prefix +
            '_mf' + suffix + '">' + options + '</select>';
    }
    else if (type == 'select' ) {
        return '<select id="' + prefix + '_mf' + suffix + '" name="' + prefix +
            '_mf' + suffix + '">' +
            '<option value="string">String</option>' +
            '<option value="number">Number</option>' +
            '<option value="boolean">Boolean</option>' +
            '<option value="list">List</option>' +
            '</select>';
    }
}

function update_filter_regex(jElem) {
    current_filter_regex = null;
    jElem.parents('.filter').children('.status-error').remove();
    if (current_filter_regex_on && current_filter.trim().length > 0) {
        try {
            current_filter_regex = new RegExp(current_filter,'i');
        } catch (e) {
            jElem.parents('.filter').append('<p class="status-error">' +
                                            fmt_escape_html(e.message) + '</p>');
        }
    }
}

function update_filter_regex_mode() {
    current_filter_regex_on = $(this).is(':checked');
    update_filter_regex($(this));
    partial_update();
}

function update_filter() {
    current_filter = $(this).val();
    var table = $(this).parents('table').first();
    table.removeClass('filter-active');
    if ($(this).val() != '') {
        table.addClass('filter-active');
    }
    update_filter_regex($(this));
    partial_update();
}

function update_truncate() {
    var current_truncate_str =
        $(this).val().replace(new RegExp('\\D', 'g'), '');
    if (current_truncate_str == '') {
        current_truncate_str = '0';
    }
    if ($(this).val() != current_truncate_str) {
        $(this).val(current_truncate_str);
    }
    var current_truncate = parseInt(current_truncate_str, 10);
    store_pref('truncate', current_truncate);
    partial_update();
}

function setup_visibility() {
    $('div.section,div.section-hidden').each(function(_index) {
        if ($(this).hasClass("disable-pref")) {
            return;
        }
        var pref = section_pref(current_template,
                                $(this).children('h2').text());
        var show = get_pref(pref);
        if (show == null) {
            show = $(this).hasClass('section');
        }
        else {
            show = show == 't';
        }
        if (show) {
            $(this).addClass('section-visible');
            // Workaround for... something. Although div.hider is
            // display:block anyway, not explicitly setting this
            // prevents the first slideToggle() from animating
            // successfully; instead the element just vanishes.
            $(this).find('.hider').attr('style', 'display:block;');
        }
        else {
            $(this).addClass('section-invisible');
        }
    });
}

function toggle_visibility(item) {
    var hider = item.next();
    var all = item.parent();
    var pref = section_pref(current_template, item.text());
    item.next().slideToggle(100);
    if (all.hasClass('section-visible')) {
        if (all.hasClass('section'))
            store_pref(pref, 'f');
        else
            clear_pref(pref);
        all.removeClass('section-visible');
        all.addClass('section-invisible');
    }
    else {
        if (all.hasClass('section-hidden')) {
            store_pref(pref, 't');
        } else {
            clear_pref(pref);
        }
        all.removeClass('section-invisible');
        all.addClass('section-visible');
    }
}

function publish_msg(params0) {
    try {
        var params = params_magic(params0);
        publish_msg0(params);
    } catch (e) {
        show_popup('warn', fmt_escape_html(e));
        return false;
    }
}

function apply_delivery_time(params, annotations) {
    var deliver_at = params['deliver_at'];
    var delay = params['delay_seconds'];
    delete params['deliver_at'];
    delete params['delay_seconds'];
    var has_at = deliver_at != undefined && deliver_at != '';
    var has_delay = delay != undefined && delay != '';
    if (!has_at && !has_delay) return annotations;
    if (has_at && has_delay)
        throw('Set either "Deliver at" or a delay, not both');
    if (annotations['x-opt-delivery-time'] != undefined)
        throw('x-opt-delivery-time is set both here and in the annotations');
    var time;
    if (has_at) {
        time = new Date(deliver_at).getTime();
    } else {
        time = Date.now() + Math.round(parseFloat(delay) * 1000);
    }
    if (isNaN(time))
        throw('Invalid delivery time');
    annotations['x-opt-delivery-time'] = time;
    return annotations;
}

var ACKMODES_AMQP091 = [['ack_requeue_true', 'Nack message requeue true'],
                        ['ack_requeue_false', 'Automatic ack'],
                        ['reject_requeue_true', 'Reject requeue true'],
                        ['reject_requeue_false', 'Reject requeue false']];

var ACKMODES_AMQP = [['ack_requeue_true', 'Released'],
                     ['ack_requeue_false', 'Accepted'],
                     ['reject_requeue_false', 'Rejected'],
                     ['modify', 'Modified']];

function parse_int_in_range(name, value, min, max) {
    var n = Number(value);
    if (!Number.isInteger(n) || n < min || n > max)
        throw(name + ' must be an integer between ' + min + ' and ' + max);
    return n;
}

function publish_amqp_params(params) {
    var int_props = ['group_sequence', 'absolute_expiry_time', 'creation_time'];
    var props = {};
    var amqp_props = params['amqpprops'] || {};
    for (var name in amqp_props) {
        var value = amqp_props[name];
        if (value == '') continue;
        if (int_props.indexOf(name) != -1) {
            value = parseInt(value, 10);
            if (isNaN(value))
                throw(name + ' must be an integer');
        }
        props[name] = value;
    }
    var header = {durable: true};
    if (params['amqp_priority'] != '')
        header['priority'] = parse_int_in_range('Priority', params['amqp_priority'], 0, 255);
    if (params['amqp_ttl'] != '')
        header['ttl'] = parse_int_in_range('TTL', params['amqp_ttl'], 0, 4294967295);
    params['header'] = header;
    params['properties'] = props;
    params['application_properties'] = params['appprops'] || {};
    params['message_annotations'] = apply_delivery_time(
        params, params['annotations'] == undefined ? {} : params['annotations']);
    delete params['headers'];
    delete params['props'];
    delete params['amqpprops'];
    delete params['appprops'];
    delete params['annotations'];
    delete params['amqp_priority'];
    delete params['amqp_ttl'];
}

function publish_msg0(params) {
    var path = fill_path_template('/exchanges/:vhost/:name/publish', params);
    if (params['protocol'] == 'amqp') {
        publish_amqp_params(params);
        publish_req(path, params);
        return;
    }
    delete params['amqpprops'];
    delete params['appprops'];
    params['properties'] = {};
    params['properties']['delivery_mode'] = parseInt(params['delivery_mode']);
    if (params['headers'] != '')
        params['properties']['headers'] = params['headers'];
    var props = [['content_type',     'str'],
                 ['content_encoding', 'str'],
                 ['correlation_id',   'str'],
                 ['reply_to',         'str'],
                 ['expiration',       'str'],
                 ['message_id',       'str'],
                 ['type',             'str'],
                 ['user_id',          'str'],
                 ['app_id',           'str'],
                 ['cluster_id',       'str'],
                 ['priority',         'int'],
                 ['timestamp',        'int']];
    for (var i in props) {
        var name = props[i][0];
        var type = props[i][1];
        if (params['props'][name] != undefined && params['props'][name] != '') {
            var value = params['props'][name];
            if (type == 'int') value = parseInt(value);
            params['properties'][name] = value;
        }
    }
    publish_req(path, params);
}

function publish_req(path, params) {
    with_req('POST', path, JSON.stringify(params), function(resp) {
            var result = JSON.parse(resp.responseText);
            if (result.routed) {
                show_popup('info', 'Message published.');
            } else {
                show_popup('warn', 'Message published, but not routed.');
            }
        });
}

function get_msgs(params0) {
    var params;
    try {
        params = params_magic(params0);
    } catch (e) {
        show_popup('warn', fmt_escape_html(e));
        return false;
    }
    try {
        params['annotations'] = apply_delivery_time(
            params, params['modannotations'] == undefined ? {} : params['modannotations']);
    } catch (e) {
        show_popup('warn', fmt_escape_html(e));
        return false;
    }
    delete params['modannotations'];
    params['delivery_failed'] = params['delivery_failed'] == 'true';
    params['undeliverable_here'] = params['undeliverable_here'] == 'true';
    var path = fill_path_template('/queues/:vhost/:name/get', params);
    with_req('POST', path, JSON.stringify(params), function(resp) {
            var msgs = JSON.parse(resp.responseText);
            if (msgs.length == 0) {
                show_popup('info', 'Queue is empty');
            } else {
                $('#msg-wrapper').slideUp(200);
                replace_content('msg-wrapper', format('messages', {'msgs': msgs}));
                $('#msg-wrapper').slideDown(200);
            }
        });
}

// The formats a message fetched by "Get messages" can be copied as. The
// messages template renders one button per format that applies to a message,
// so adding a format here is all it takes to offer it in the UI.
var COPY_FORMATS = {
    'payload': {
        label:   'Copy payload',
        applies: function(msg) { return true; },
        render:  function(msg) { return msg.payload; }
    },
    'json': {
        label:   'Copy JSON',
        applies: function(msg) { return json_payload(msg) !== null; },
        render:  function(msg) { return JSON.stringify(json_payload(msg), null, 2); }
    },
    'base64': {
        label:   'Copy base64',
        // A base64 payload is already base64 under 'payload'.
        applies: function(msg) { return msg.payload_encoding != 'base64'; },
        render:  function(msg) { return b64_encode_utf8(msg.payload); }
    },
    'message': {
        label:   'Copy message',
        applies: function(msg) { return true; },
        render:  function(msg) { return JSON.stringify(message_envelope(msg), null, 2); }
    }
};

// Copies a message fetched by "Get messages" to the clipboard. The message is
// read back from the data-message attribute written by the messages template,
// nothing is re-fetched and no queue state is touched.
function copy_message(button, format) {
    var msg = JSON.parse(button.parentNode.getAttribute('data-message'));
    copy_to_clipboard(COPY_FORMATS[format].render(msg), function() {
        flash_button(button, 'Copied!');
    });
}

// The payload parsed as JSON, or null when it is not a JSON object or array.
// A payload that is not JSON at all, or that is a bare number or string, gains
// nothing from being pretty-printed and is left to the other formats.
function json_payload(msg) {
    try {
        var parsed = JSON.parse(msg.payload);
        return typeof parsed === 'object' ? parsed : null;
    } catch (e) {
        return null;
    }
}

// Everything the broker returned about the message, minus the queue depth it
// reports alongside it, which is not part of the message itself.
function message_envelope(msg) {
    var envelope = {};
    for (var key in msg) {
        if (key != 'message_count') envelope[key] = msg[key];
    }
    return envelope;
}

// Briefly shows a different label on a button to confirm what it just did.
function flash_button(button, label) {
    var original = button.innerHTML;
    button.innerHTML = label;
    button.disabled = true;
    setTimeout(function() {
        button.innerHTML = original;
        button.disabled = false;
    }, 1500);
}

function copy_to_clipboard(text, on_copied) {
    // The Clipboard API is only available in secure contexts, fall back to a
    // hidden textarea when the UI is served over plain HTTP.
    if (navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(text).then(on_copied, function() {
            if (copy_to_clipboard0(text)) on_copied();
        });
    } else {
        if (copy_to_clipboard0(text)) on_copied();
    }
}

function copy_to_clipboard0(text) {
    var textarea = document.createElement('textarea');
    textarea.value = text;
    textarea.setAttribute('readonly', '');
    textarea.style.position = 'fixed';
    textarea.style.left = '-1000px';
    document.body.appendChild(textarea);
    textarea.focus();
    textarea.select();
    var copied = false;
    try {
        copied = document.execCommand('copy');
    } catch (e) {
        copied = false;
    }
    document.body.removeChild(textarea);
    return copied;
}

// btoa() only accepts code points below 256, so encode the payload as UTF-8
// bytes first. Built one character at a time rather than with an apply/spread
// so that large payloads cannot overflow the call stack.
function b64_encode_utf8(str) {
    var bytes = new TextEncoder().encode(str);
    var binary = '';
    for (var i = 0; i < bytes.length; i++) {
        binary += String.fromCharCode(bytes[i]);
    }
    return btoa(binary);
}

function with_reqs(reqs, acc, fun) {
    if (keys(reqs).length > 0) {
        var key = keys(reqs)[0];
        with_req('GET', reqs[key], null, function(resp) {
                if (key.startsWith("extra_")) {
                    var extraContent = acc["extra_content"];
                    extraContent[key] = JSON.parse(resp.responseText);
                    acc["extra_content"] = extraContent;
                } else {
                    acc[key] = JSON.parse(resp.responseText);
                }
                var remainder = {};
                for (var k in reqs) {
                    if (k != key) remainder[k] = reqs[k];
                }
                with_reqs(remainder, acc, fun);
            });
    }
    else {
        fun(acc);
    }
}

function replace_content(id, html) {
    $("#" + id).html(html);
}

function format(template, json) {
    try {
        var fn = COMPILED_TEMPLATES[template];
        if (!fn) throw new Error('Template not found: ' + template);
        var model = Object.assign({}, json, {settings: window.app_settings});
        return fn.call(model, model, model);
    } catch (err) {
        clearInterval(timer);
        console.log("Uncaught error: " + err);
        console.log("Stack: " + err['stack']);
        debug(err['name'] + ": " + err['message'] + "\n" + err['stack'] + "\n");
    }
}

function maybe_format_extra_queue_content(queue, extraContent) {
    var content = '';
    for (var i = 0; i < QUEUE_EXTRA_CONTENT.length; i++) {
        content += QUEUE_EXTRA_CONTENT[i](queue, extraContent);
    }
    return content;
}

function update_status(status) {
    var text;
    var next_try = new Date(new Date().getTime() + timer_interval);
    if (status == 'ok')
        text = "Refreshed " + fmt_date(new Date());
    else if (status == 'error') {
        text = "Error: could not connect to server";
        if (last_successful_connect) {
            text += " since " + fmt_date(last_successful_connect);
        }
        text += ". Will retry at " + fmt_date(next_try) + ".";
    }
    else if (status == 'timeout') {
        text = "Error: timed out talking to the server. Will retry at " +
            fmt_date(next_try) + ".";
    }
    else
        throw("Unknown status " + status);

    var html = format('status', {status: status, text: text});
    replace_content('status', html);
}



function with_req(method, path, body, fun, on404fun) {
    if (password_change_in_progress) {
        return;
    }
    if(!has_auth_credentials()) {
        clear_auth();
        location.reload();
        return;
    }
    var req = xmlHttpRequest();
    req.open(method, 'api' + path, true );
    var header = authorization_header();
    if (header !== null) {
        req.setRequestHeader('authorization', header);
    }
    req.setRequestHeader('x-vhost', current_vhost);
    if (typeof body === 'string') {
        req.setRequestHeader('content-type', 'application/json');
    }
    req.onreadystatechange = function () {
        if (req.readyState == 4) {
            var ix = outstanding_reqs.indexOf(req);
            if (ix != -1) {
                outstanding_reqs.splice(ix, 1);
            }
            if (check_bad_response(req, !on404fun, on404fun)) {
                last_successful_connect = new Date();
                fun(req);
            }
        }
    };
    outstanding_reqs.push(req);
    req.send(body);
}

function get(url, accept, callback) {
  var req = new XMLHttpRequest();
  req.open("GET", url);
  req.setRequestHeader("Accept", accept);

  req.onreadystatechange = function() {
    if (req.readyState == XMLHttpRequest.DONE) {
      callback(req);
    }
  };
  req.send();

}

function sync_get(path) {
    return sync_req('GET', [], path);
}

function sync_put(sammy, path_template) {
    return sync_req('PUT', sammy.params, path_template);
}

function sync_delete(sammy, path_template, options) {
    return sync_req('DELETE', sammy.params, path_template, options);
}

function sync_post(sammy, path_template) {
    return sync_req('POST', sammy.params, path_template);
}

function sync_req(type, params0, path_template, options) {
    var params;
    var path;
    try {
        params = params_magic(params0);
        path = fill_path_template(path_template, params);
    } catch (e) {
        show_popup('warn', fmt_escape_html(e));
        return false;
    }
    var req = xmlHttpRequest();
    req.open(type, 'api' + path, false);
    req.setRequestHeader('content-type', 'application/json');
    req.setRequestHeader('authorization', authorization_header());

    if (options != undefined || options != null) {
        if (options.headers != undefined || options.headers != null) {
            jQuery.each(options.headers, function (k, v) {
            req.setRequestHeader(k, v);
            });
        }
    }

    try {
        if (type == 'GET')
            req.send(null);
        else
            req.send(JSON.stringify(params));
    }
    catch (e) {
        if (e.number == 0x80004004) {
            // 0x80004004 means "Operation aborted."
            // https://support.microsoft.com/kb/186063
            // MSIE6 appears to do this in response to HTTP 204.
        }
    }

    if (check_bad_response(req, false)) {
        if (type == 'GET')
            return req.responseText;
        else
            // rabbitmq/rabbitmq-management#732
            // https://developer.mozilla.org/en-US/docs/Glossary/Truthy
            return {result: true, http_status: req.status, req_params: params, responseText: req.responseText};
    }
    else {
        return false;
    }
}
function initiate_logout(oauth, error = "") {
    renderWarningMessageInLoginStatus(oauth, error);
}
/**
 * Handle bad http response
 * @param {*} req
 * @param {*} full_page_404 In case of 404, reload entire html page with the error message
 * @param {*} on404fun In case of 404, call this function or else show a popup error message
 * @returns true if there was no bad response
 */
function check_bad_response(req, full_page_404, on404fun) {
    // 1223 == 204 - see https://www.enhanceie.com/ie/bugs.asp
    // MSIE7 and 8 appear to do this in response to HTTP 204.
    if ((req.status >= 200 && req.status < 300) || req.status == 1223) {
        return true;
    }
    else if (password_change_in_progress) {
        return false;
    }
    else if (req.status == 404 && full_page_404) {
        var html = format('404', {});
        replace_content('main', html);
    }
    else if (req.status >= 400 && req.status <= 404) {
        let response = JSON.parse(req.responseText);
        var error = response.error;
        if (typeof(error) != 'string') {
            error = JSON.stringify(error);
        }
        let reason = response.reason;
        if (typeof(reason) != 'string') {
            reason = JSON.stringify(reason);
        }
        if (    error == 'bad_request' ||
                error == 'not_found'  ||
                reason == 'Not Found' ||
                error == 'not_authorised' ||
                error == 'not_authorized') {
            if ((req.status == 401 || req.status == 403) && oauth.enabled) {
                initiate_logout(oauth, fmt_escape_html(reason));
            } else if (on404fun && (typeof on404fun === 'function') && req.status == 404) {
                on404fun(response);
            } else {
                show_popup('warn', fmt_escape_html(format_error_response(response, reason)));
            }
        } else if (error == 'page_out_of_range') {
            var seconds = 60;
            if (last_page_out_of_range_error > 0)
                    seconds = (new Date().getTime() - last_page_out_of_range_error.getTime())/1000;
            if (seconds > 3) {
                 console.log('server reports page is out of range, redirecting to page 1');
                 var contexts = {
                     "queues": "queues",
                     "exchanges": "exchanges",
                     "connections": "connections",
                     "channels": "channels",
                     "users": "users",
                     "stream/connections": "streamConnections"
                 };
                 var matches = /api\/(.*)\?/.exec(req.responseURL);
                 if (matches != null && matches.length > 1) {
                     var path = Object.keys(contexts).find(function(prefix) {
                         return matches[1].indexOf(prefix) == 0;
                     });
                     if (path !== undefined) {
                         update_pages(contexts[path], 1);
                     }
                 } else update_pages(current_template, 1);

                 last_page_out_of_range_error = new Date();
            }
        } else if (error == 'invalid_pagination_parameters') {
            // Pagination settings are stored before they are sent, so reset
            // them, otherwise every later visit to the page would fail the
            // same way.
            show_popup('warn', fmt_escape_html('The pagination settings of this page were reset: ' + reason));
            ['_current_page_number', '_current_page_size', '_current_filter_name',
             '_current_filter_field', '_current_regex'].forEach(function(suffix) {
                clear_pref(current_template + suffix);
            });
            render_paginated(current_template);
        }
    }
    else if (req.status == 408) {
        update_status('timeout');
    }
    else if (req.status == 0) { // Non-MSIE: could not connect
        update_status('error');
    }
    else if (req.status > 12000) { // MSIE: could not connect
        update_status('error');
    }
    else if (req.status == 503) { // Proxy: could not connect
        update_status('error');
    }
    else {
        debug("Management API returned status code " + req.status + " - <strong>" + fmt_escape_html_one_line(req.responseText) + "</strong>");
        clearInterval(timer);
    }

    return false;
}

function fill_path_template(template, params) {
    var re = /:[a-zA-Z_]*/g;
    return template.replace(re, function(m) {
            var str = esc(params[m.substring(1)]);
            if (str == '') {
                throw(m.substring(1) + " is required");
            }
            return str;
        });
}

function params_magic(params) {
    return check_password(maybe_remove_fields(collapse_multifields(params)));
}

function collapse_multifields(params0) {
    function set(x) { return x != '' && x != undefined }

    var params = {};
    var ks = keys(params0);
    var ids = [];
    for (i in ks) {
        var key = ks[i];
        var match = key.match(/([a-z]*)_([0-9_]*)_mftype/);
        var match2 = key.match(/[a-z]*_[0-9_]*_mfkey/);
        var match3 = key.match(/[a-z]*_[0-9_]*_mfvalue/);
        if (match == null && match2 == null && match3 == null) {
            params[key] = params0[key];
        }
        else if (match == null) {
            // Do nothing, value is handled below
        }
        else {
            var name = match[1];
            var id = match[2];
            ids.push([name, id]);
        }
    }
    ids.sort();
    var id_map = {};
    for (i in ids) {
        var name = ids[i][0];
        var id = ids[i][1];
        if (params[name] == undefined) {
            params[name] = {};
            id_map[name] = {};
        }
        var id_parts = id.split('_');
        var k = params0[name + '_' + id_parts[0] + '_mfkey'];
        var v = params0[name + '_' + id + '_mfvalue'];
        var t = params0[name + '_' + id + '_mftype'];
        var val = null;
        var top_level = id_parts.length == 1;
        if (t == 'list') {
            val = [];
            id_map[name][id] = val;
        }
        else if ((set(k) && top_level) || set(v)) {
            if (t == 'boolean') {
                if (v != 'true' && v != 'false')
                    throw(k + ' must be "true" or "false"; got ' + v);
                val = (v == 'true');
            }
            else if (t == 'number') {
                var n = parseFloat(v);
                if (isNaN(n))
                    throw(k + ' must be a number; got ' + v);
                val = n;
            }
            else {
                val = v;
            }
        }
        if (val != null) {
            if (top_level) {
                params[name][k] = val;
            }
            else {
                var prefix = id_parts.slice(0, id_parts.length - 1).join('_');
                id_map[name][prefix].push(val);
            }
        }
    }
    if (has_own_key(params, 'queuetype')) {
        var the_queue_type = params['queuetype'];
        delete params['queuetype'];
        if (the_queue_type != 'default') {
            if (params['arguments'] == undefined) {
                params['arguments'] = {};
            }
            params['arguments']['x-queue-type'] = the_queue_type;
        }
        params = Object.assign(params, QUEUE_TYPE[the_queue_type].params)
    }
    return params;
}

function check_password(params) {
    if (params['password'] != undefined) {
        if (params['password'] == '') {
            throw("Please specify a password.");
        }
        if (params['password'] != params['password_confirm']) {
            throw("Passwords do not match.");
        }
        delete params['password_confirm'];
    }

    return params;
}

function maybe_remove_fields(params) {
    $('.controls-appearance').each(function(index) {
        var options = $(this).get(0).options;
        var selected = $(this).val();

        for (i = 0; i < options.length; i++) {
            var option = options[i].value;
            if (option != selected) {
                delete params[option];
            }
        }
        delete params[$(this).attr('name')];
    });
    return params;
}

function put_parameter(sammy, mandatory_keys, num_keys, bool_keys,
                       arrayable_keys) {
    for (var i in sammy.params) {
        if (i === 'length' || !has_own_key(sammy.params, i)) continue;
        if (sammy.params[i] == '' && !has_key(mandatory_keys, i)) {
            delete sammy.params[i];
        }
        else if (has_key(num_keys, i)) {
            sammy.params[i] = parseInt(sammy.params[i]);
        }
        else if (has_key(bool_keys, i)) {
            sammy.params[i] = sammy.params[i] == 'true';
        }
        else if (has_key(arrayable_keys, i)) {
            sammy.params[i] = sammy.params[i].split(' ');
            if (sammy.params[i].length == 1) {
                sammy.params[i] = sammy.params[i][0];
            }
        }
    }
    var params = {"component": sammy.params.component,
                  "vhost":     sammy.params.vhost,
                  "name":      sammy.params.name,
                  "value":     params_magic(sammy.params)};
    delete params.value.vhost;
    delete params.value.component;
    delete params.value.name;
    sammy.params = params;
    if (sync_put(sammy, '/parameters/:component/:vhost/:name')) update();
}

function put_cast_params(sammy, path, mandatory_keys, num_keys, bool_keys) {
    for (var i in sammy.params) {
        if (i === 'length' || !has_own_key(sammy.params, i)) continue;
        if (sammy.params[i] == '' && !has_key(mandatory_keys, i)) {
            delete sammy.params[i];
        }
        else if (has_key(num_keys, i)) {
            sammy.params[i] = parseInt(sammy.params[i]);
        }
        else if (has_key(bool_keys, i)) {
            sammy.params[i] = sammy.params[i] == 'true';
        }
    }
    if (sync_put(sammy, path)) update();
}

function has_key(keys, key) {
    return keys != null && keys.indexOf(key) !== -1;
}

// A query string or form field can name a parameter `hasOwnProperty`,
// which shadows the method on the map being read.
function has_own_key(params, key) {
    return Object.prototype.hasOwnProperty.call(params, key);
}

function update_column_options(sammy) {
    var mode = sammy.params['mode'];
    for (var group in COLUMNS[mode]) {
        var options = COLUMNS[mode][group];
        for (var i = 0; i < options.length; i++) {
            var key = options[i][0];
            var value = sammy.params[mode + '-' + key] != undefined;
            store_pref('column-' + mode + '-' + key, value);
        }
    }

    partial_update();
}

function debug(str) {
    $('<p>' + str + '</p>').appendTo('#debug');
}

function keys(obj) {
    var ks = [];
    for (var k in obj) {
        ks.push(k);
    }
    return ks;
}

// Don't use the jQuery AJAX support, it seems to have trouble reporting
// server-down type errors.
function xmlHttpRequest() {
    var res;
    try {
        res = new XMLHttpRequest();
    }
    catch(e) {
        res = new ActiveXObject("Microsoft.XMLHttp");
    }
    return res;
}


(function($){
    $.fn.extend({
        center: function () {
            return this.each(function() {
                var top = ($(window).height() - $(this).outerHeight()) / 2;
                var left = ($(window).width() - $(this).outerWidth()) / 2;
                $(this).css({margin:0, top: (top > 0 ? top : 0)+'px', left: (left > 0 ? left : 0)+'px'});
            });
        }
    });
})(jQuery);

function debounce(f, delay) {
    var timeout = null;

    return function() {
        var obj = this;
        var args = arguments;

        function delayed () {
            f.apply(obj, args);
            timeout = null;
        }
        if (timeout) clearTimeout(timeout);
        timeout = setTimeout(delayed, delay);
    }
}

function rename_multifield(params, from, to) {
    var new_params = {};
    for(var key in params){
        var match = key.match("^" + from + "_[0-9_]*_mftype$");
        var match2 = key.match("^" + from +  "_[0-9_]*_mfkey$");
        var match3 = key.match("^" + from + "_[0-9_]*_mfvalue$");
        if (match != null) {
            new_params[match[0].replace(from, to)] = params[match];
        }
        else if (match2 != null) {
            new_params[match2[0].replace(from, to)] = params[match2];
        }
        else if (match3 != null) {
            new_params[match3[0].replace(from, to)] = params[match3];
        }
        else {
            new_params[key] = params[key]
        }
    }
    return new_params;
}

function select_queue_type(queuetype) {
    queue_type = queuetype.value;
    update();
}

function is_internal(queue) {
    return queue.internal;
}

function get_queue_type (queue) {
    if (QUEUE_TYPE.hasOwnProperty(queue.type)) {
        return queue.type;
    } else {
        return "default";
    }
}

function is_quorum(queue) {
    return get_queue_type(queue) === "quorum";
}

function is_stream(queue) {
    return get_queue_type(queue) === "stream";
}

function is_classic(queue) {
    return get_queue_type(queue) === "classic";
}

function ensure_queues_chart_range() {
    var range = get_pref('chart-range');
    // Note: the queues page uses the 'basic' range type
    var fixup_range;
    var valid_range = false;
    var range_type = get_chart_range_type('queues');
    var chart_periods = CHART_RANGES[range_type];
    for (var i = 0; i < chart_periods.length; ++i) {
        var data = chart_periods[i];
        var val = data[0];
        if (range === val) {
            valid_range = true;
            break;
        }
        // If the range needs to be adjusted, use the last
        // valid one
        fixup_range = val;
    }
    if (!valid_range) {
        store_pref('chart-range', fixup_range);
    }
}

function get_chart_range_type(arg) {
   /*
    * 'arg' can be:
    * lengths-over for the Overview page
    * lengths-q for the per-queue page
    * queues for setting up the queues range
    */
    if (arg === 'lengths-over') {
        return 'global';
    }
    if (arg === 'msg-rates-over') {
        return 'global';
    }
    if (arg === 'lengths-q') {
        return 'basic';
    }
    if (arg === 'msg-rates-q') {
        return 'basic';
    }
    if (arg === 'queues') {
        return 'basic';
    }
    if (arg === 'queue-churn') {
        return 'basic';
    }
    if (arg === 'channel-churn') {
        return 'basic';
    }
    if (arg === 'connection-churn') {
        return 'basic';
    }

    console.log('[WARNING]: range type not found for arg: ' + arg);
    return 'basic';
}

function check_version() {
    let curVersion = sync_get('/version')
    let storedVersion = get_pref('version')
    if (!storedVersion || storedVersion != curVersion) {
        store_pref('version', curVersion)
        location.reload()
    }
}

var password_change_in_progress = false;

function change_own_password(sammy) {
    var params = params_magic(sammy.params);
    var path = 'api' + fill_path_template('/users/:username', params);
    var new_password = sammy.params['password'];
    var username = sammy.params['username'];
    var done = false;

    password_change_in_progress = true;
    pause_auto_refresh();
    abort_outstanding_reqs();

    function finish() {
        if (done) return;
        done = true;
        password_change_in_progress = false;
        resume_auto_refresh();
    }

    var timeout = setTimeout(function() {
        finish();
        show_popup('warn',
            'Password change request timed out. Please try logging in again.');
    }, 30000);

    var req = xmlHttpRequest();
    req.open('PUT', path, true);
    req.setRequestHeader('content-type', 'application/json');
    req.setRequestHeader('authorization', authorization_header());
    req.onreadystatechange = function() {
        if (req.readyState == 4 && !done) {
            clearTimeout(timeout);
            if (req.status >= 200 && req.status < 300) {
                // Re-login via api/login so encrypted-credential mode stores
                // a fresh token instead of plaintext Basic credentials.
                login(username, new_password);
                finish();
                go_to('#/users');
            } else {
                finish();
                check_bad_response(req, false);
            }
        }
    };
    req.send(JSON.stringify(params));
}
