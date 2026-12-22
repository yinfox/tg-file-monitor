import unittest
from unittest.mock import Mock, patch

import app.app as app_module
from app import drama_library
from app import drama_subscriptions as subscriptions


class DramaSubscriptionsTest(unittest.TestCase):
    def setUp(self):
        self.client = app_module.app.test_client()
        with self.client.session_transaction() as session:
            session['logged_in'] = True
        app_module._DRAMA_SUBSCRIPTIONS_CACHE.clear()
        app_module._DRAMA_MISC_CACHE.clear()
        app_module._DRAMA_MISC_CACHE.clear()
        self.config = {'drama_calendar': {'moviepilot_sync': {'enabled': True, 'base_url': 'http://mp', 'api_token': 'secret'}}}

    def test_cards_support_old_and_new_moviepilot_ids_and_distinct_seasons(self):
        cards = subscriptions.subscription_cards([
            {'name': '电影', 'type': '电影', 'tmdbid': 1, 'poster': '/movie.jpg'},
            {'name': '剧集', 'type': '电视剧', 'media_source': 'tmdb', 'media_id': '2', 'season': 1},
            {'name': '剧集', 'type': '电视剧', 'media_source': 'themoviedb', 'media_id': '2', 'season': 2},
            {'name': '重复剧集', 'type': '电视剧', 'tmdbid': 2, 'season': 1},
            {'name': '豆瓣订阅', 'type': '电影', 'media_source': 'douban', 'media_id': '3'},
            {'name': '音乐', 'type': '音乐'},
        ])
        self.assertEqual(len(cards), 4)
        self.assertEqual(cards[0]['poster'], 'https://image.tmdb.org/t/p/w342/movie.jpg')
        self.assertEqual(cards[1]['tmdb_url'], 'https://www.themoviedb.org/tv/2')
        self.assertEqual(cards[3]['tmdb_id'], 0)

    def test_poster_urls_are_limited_to_tmdb(self):
        for url in ['https://example.com/p.jpg', '//evil/p.jpg', 'javascript:alert(1)', 'https://image.tmdb.org.evil/t/p/w500/p.jpg']:
            self.assertEqual(subscriptions.tmdb_poster(url), '')
        self.assertEqual(subscriptions.tmdb_poster('https://image.tmdb.org/t/p/w500/p.jpg'), 'https://image.tmdb.org/t/p/w342/p.jpg')

    def test_poster_lookup_rejects_people_and_prefers_popular_match(self):
        get = Mock(return_value=Mock(status_code=200))
        get.return_value.json.return_value = {'results': [
            {'id': 1, 'name': '同名', 'media_type': 'person', 'poster_path': '/person.jpg', 'popularity': 99},
            {'id': 2, 'title': '同名', 'media_type': 'movie', 'poster_path': '/movie.jpg', 'popularity': 5},
            {'id': 3, 'name': '同名', 'media_type': 'tv', 'poster_path': '/tv.jpg', 'popularity': 50},
        ]}
        result = subscriptions.resolve_poster(get, 'key', 'zh-CN', title='同名')
        self.assertEqual(result['media_type'], 'tv')
        self.assertTrue(result['poster'].endswith('/tv.jpg'))
        get.return_value.json.return_value = {'results': [
            {'id': 1, 'name': '同名', 'media_type': 'person', 'poster_path': '/person.jpg'},
        ]}
        result = subscriptions.resolve_poster(get, 'key', 'zh-CN', title='同名')
        self.assertEqual(result['poster'], '')

    def test_poster_lookup_relaxes_year_filter_when_it_kills_all_matches(self):
        get = Mock(return_value=Mock(status_code=200))
        get.return_value.json.return_value = {'results': [
            {'id': 7, 'name': '剧集', 'media_type': 'tv', 'poster_path': '/tv.jpg', 'first_air_date': '2024-01-01'},
        ]}
        result = subscriptions.resolve_poster(get, 'key', 'zh-CN', title='剧集', kind='tv', year='2023')
        self.assertTrue(result['poster'].endswith('/tv.jpg'))

    def test_subscriptions_api_always_serves_local_library(self):
        library = {'version': 1, 'updated_at': '', 'items': []}
        app_module.drama_library.upsert_item(library, '本机订阅', source='manual', media_type='tv', tmdbid=42)
        with patch.object(app_module, 'load_config', return_value=self.config), patch.object(app_module.drama_library, 'load_library', return_value=library), patch.object(app_module, '_watch_calendar_subscription_items', return_value=([], '')):
            result = self.client.get('/api/drama_calendar/subscriptions').get_json()
        self.assertEqual(result['source'], 'local')
        self.assertEqual(result['items'][0]['title'], '本机订阅')
        self.assertEqual(result['items'][0]['tmdb_id'], 42)
        self.assertEqual(result['items'][0]['tmdb_url'], 'https://www.themoviedb.org/tv/42')

    def test_subscriptions_api_enriches_from_moviepilot(self):
        library = {'version': 1, 'updated_at': '', 'items': []}
        app_module.drama_library.upsert_item(library, '本机订阅', source='manual', media_type='tv')
        mp_items = [{'name': '本机订阅', 'type': '电视剧', 'tmdbid': 42, 'poster': '/p.jpg', 'total_episode': 12, 'year': '2024'}]
        with patch.object(app_module, 'load_config', return_value=self.config), patch.object(app_module.drama_library, 'load_library', return_value=library), patch.object(app_module, '_watch_calendar_subscription_items', return_value=(mp_items, '')):
            result = self.client.get('/api/drama_calendar/subscriptions').get_json()
        item = result['items'][0]
        self.assertEqual(item['tmdb_id'], 42)
        self.assertEqual(item['poster'], 'https://image.tmdb.org/t/p/w342/p.jpg')
        self.assertEqual(item['year'], '2024')
        # MP 订阅卡片自带的总集数必须透传到海报墙条目，否则角标只显示「N 集」没有总数
        self.assertEqual(item['total_episode'], 12)

    def test_read_api_does_not_leak_moviepilot_tokens(self):
        with patch.object(app_module, 'load_config', return_value=self.config):
            for url in ['/api/drama_calendar/subscriptions', '/api/drama_calendar/subscriptions?refresh=1']:
                response = self.client.get(url)
                self.assertEqual(response.status_code, 200)
                self.assertNotIn('secret', response.get_data(as_text=True))

    def test_endpoints_require_login(self):
        client = app_module.app.test_client()
        for url in ['/api/drama_calendar/subscriptions', '/api/drama_calendar/subscription_poster?title=test']:
            self.assertEqual(client.get(url).status_code, 302)

    def test_tmdb_error_preserves_placeholder(self):
        get = Mock(side_effect=OSError('offline'))
        result = subscriptions.resolve_poster(get, 'key', 'zh-CN', title='电影', kind='movie', tmdb_id=123)
        self.assertEqual(result['poster'], '')
        self.assertTrue(result['message'])

    def test_poster_lookup_matches_chinese_translation_via_translations_fallback(self):
        """「终极名单」场景：搜索只返回原文名 The Terminal List，靠 translations 里的中文译名命中。"""
        def fake_get(url, params=None, timeout=10, proxy_scope=None):
            resp = Mock(status_code=200)
            if '/translations' in url:
                resp.json.return_value = {'translations': [
                    {'iso_639_1': 'zh', 'iso_3166_1': 'SG', 'data': {'name': '终极名单'}},
                ]}
            else:
                resp.json.return_value = {'results': [
                    {'id': 120911, 'name': 'The Terminal List', 'original_name': 'The Terminal List',
                     'media_type': 'tv', 'poster_path': '/tl.jpg', 'first_air_date': '2022-07-01', 'popularity': 88},
                ]}
            return resp
        result = subscriptions.resolve_poster(fake_get, 'key', 'zh-CN', title='终极名单', kind='tv', year='2022')
        self.assertEqual(result['tmdb_id'], 120911)
        self.assertTrue(result['poster'].endswith('/tl.jpg'))

    def test_poster_lookup_tries_aliases_when_title_has_no_results(self):
        """「伊甸园之东」场景：中文名零结果时，用别名（原名/英文名）再搜。"""
        queries = []

        def fake_get(url, params=None, timeout=10, proxy_scope=None):
            params = params or {}
            queries.append(params.get('query'))
            resp = Mock(status_code=200)
            if params.get('query') == '伊甸园之东':
                resp.json.return_value = {'results': []}
            elif params.get('query') == 'East of Eden':
                resp.json.return_value = {'results': [
                    {'id': 11315, 'name': 'East of Eden', 'original_name': '에덴의 동쪽',
                     'media_type': 'tv', 'poster_path': '/ede.jpg', 'first_air_date': '2008-08-25', 'popularity': 20},
                ]}
            else:
                resp.json.return_value = {'id': 11315, 'number_of_episodes': 56}
            return resp

        result = subscriptions.resolve_poster(fake_get, 'key', 'zh-CN', title='伊甸园之东', kind='tv', year='2008',
                                              aliases=['East of Eden'])
        self.assertEqual(result['tmdb_id'], 11315)
        self.assertEqual(result['total_episode'], 56)
        self.assertIn('East of Eden', queries)


class DramaBlacklistTest(unittest.TestCase):
    def setUp(self):
        self.client = app_module.app.test_client()
        with self.client.session_transaction() as session:
            session['logged_in'] = True
        self.library = {'version': 1, 'updated_at': '', 'items': [], 'blacklist': []}

    def test_blacklist_blocks_upsert_and_api_add_removes_item(self):
        drama_library.upsert_item(self.library, '烂剧', source='manual', media_type='tv', tmdbid=55)
        entry, created = drama_library.add_to_blacklist(self.library, '烂剧', tmdbid=55)
        self.assertTrue(created)
        self.assertTrue(drama_library.is_blacklisted(self.library, '烂剧'))
        self.assertTrue(drama_library.is_blacklisted(self.library, '任意名', tmdbid=55))
        # upsert 被拦截
        item, created = drama_library.upsert_item(self.library, '烂剧', source='douban')
        self.assertIsNone(item)
        self.assertFalse(created)
        # 移出黑名单后可重新入库（先从名单删掉模拟已被清除）
        drama_library.remove_from_blacklist(self.library, title='烂剧')
        drama_library.remove_items(self.library, titles=['烂剧'])
        item, created = drama_library.upsert_item(self.library, '烂剧', source='douban')
        self.assertIsNotNone(item)
        self.assertTrue(created)

    def test_blacklist_api_add_and_remove(self):
        drama_library.upsert_item(self.library, '烂片', source='manual', media_type='movie')
        with patch.object(app_module.drama_library, 'load_library', return_value=self.library), \
             patch.object(app_module.drama_library, 'save_library', return_value=True), \
             patch.object(app_module, 'load_config', return_value={}), \
             patch.object(app_module, '_sync_removed_titles_to_moviepilot'):
            resp = self.client.post('/api/drama_calendar/blacklist', json={'action': 'add', 'title': '烂片'})
            self.assertTrue(resp.get_json()['success'])
            self.assertEqual(self.library['items'], [])
            self.assertEqual(len(self.library['blacklist']), 1)
            resp = self.client.get('/api/drama_calendar/blacklist')
            self.assertEqual(resp.get_json()['items'][0]['title'], '烂片')
            resp = self.client.post('/api/drama_calendar/blacklist', json={'action': 'remove', 'title': '烂片'})
            self.assertTrue(resp.get_json()['success'])
            self.assertEqual(self.library['blacklist'], [])

    def test_tmdb_search_returns_candidates_and_caches(self):
        config = {'drama_calendar': {'tmdb_api_key': 'k', 'tmdb_language': 'zh-CN'}}
        resp = Mock(status_code=200)
        resp.json.return_value = {'results': [
            {'id': 120911, 'name': '终极名单', 'original_name': 'The Terminal List', 'media_type': 'tv',
             'genre_ids': [10759, 18], 'first_air_date': '2022-07-01', 'poster_path': '/p.jpg', 'popularity': 88},
            {'id': 106449, 'name': '凡人修仙传', 'original_name': 'A Record of a Mortal\'s Journey to Immortality',
             'media_type': 'tv', 'genre_ids': [16, 10759, 10765], 'first_air_date': '2020-07-25', 'poster_path': '/a.jpg'},
            {'id': 9, 'name': '某演员', 'media_type': 'person'},
        ]}
        with patch.object(app_module, 'load_config', return_value=config), \
             patch.object(app_module, '_requests_get', return_value=resp):
            result = self.client.get('/api/drama_calendar/tmdb_search?query=终极名单').get_json()
            filtered = self.client.get('/api/drama_calendar/tmdb_search?query=终极名单&media_type=animation').get_json()
        self.assertTrue(result['success'])
        self.assertEqual(result['results'][0]['tmdb_id'], 120911)
        self.assertEqual(result['results'][0]['category'], 'tv')
        self.assertEqual(result['results'][1]['tmdb_id'], 106449)
        self.assertEqual(result['results'][1]['category'], 'animation')
        self.assertEqual(len(result['results']), 2)  # person 被过滤
        self.assertTrue(result['results'][0]['poster'].endswith('/p.jpg'))
        self.assertEqual([r['tmdb_id'] for r in filtered['results']], [106449])

    def test_manual_add_creates_item_and_respects_blacklist(self):
        config = {'drama_calendar': {}}
        with patch.object(app_module, 'load_config', return_value=config), \
             patch.object(app_module.drama_library, 'load_library', return_value=self.library), \
             patch.object(app_module.drama_library, 'save_library', return_value=True), \
             patch.object(app_module, '_sync_added_titles_to_moviepilot'):
            resp = self.client.post('/api/drama_calendar/manual_add',
                                    json={'title': '终极名单', 'tmdb_id': 120911, 'media_type': 'tv', 'year': '2022'})
            data = resp.get_json()
            self.assertTrue(data['success'])
            self.assertTrue(data['created'])
            self.assertEqual(self.library['items'][0]['tmdbid'], 120911)
            self.assertEqual(self.library['items'][0]['status'], 'ongoing')
            self.assertEqual(self.library['items'][0]['category'], 'tv')
            # 手动添加动漫保存为 animation，且再次添加同条目可从 tv 升级为 animation
            resp_anime = self.client.post('/api/drama_calendar/manual_add',
                                          json={'title': '凡人修仙传', 'tmdb_id': 106449, 'media_type': 'tv',
                                                'category': 'animation', 'year': '2020'})
            anime_data = resp_anime.get_json()
            self.assertTrue(anime_data['success'])
            self.assertEqual(anime_data['item']['category'], 'animation')
            self.assertEqual(self.library['items'][1]['category'], 'animation')
            # 已有 tv 条目补充 animation 分类会自动升级
            resp_upgrade = self.client.post('/api/drama_calendar/manual_add',
                                            json={'title': '终极名单', 'tmdb_id': 120911, 'media_type': 'tv',
                                                  'category': 'animation', 'year': '2022'})
            self.assertTrue(resp_upgrade.get_json()['success'])
            self.assertEqual(self.library['items'][0]['category'], 'animation')
            # 黑名单拦截
            drama_library.add_to_blacklist(self.library, '烂剧', tmdbid=999)
            resp = self.client.post('/api/drama_calendar/manual_add',
                                    json={'title': '烂剧', 'tmdb_id': 999, 'media_type': 'tv'})
            self.assertEqual(resp.status_code, 409)
            self.assertFalse(resp.get_json()['success'])

    def test_category_from_tmdb_genres(self):
        self.assertEqual(drama_library.category_from_tmdb_genres('movie', [16, 12]), 'movie')
        self.assertEqual(drama_library.category_from_tmdb_genres('tv', [16, 10759]), 'animation')
        self.assertEqual(drama_library.category_from_tmdb_genres('tv', [16, 10764]), 'animation')
        self.assertEqual(drama_library.category_from_tmdb_genres('tv', [10764]), 'variety')
        self.assertEqual(drama_library.category_from_tmdb_genres('tv', [10767]), 'variety')
        self.assertEqual(drama_library.category_from_tmdb_genres('tv', [18, 80]), 'tv')

    def test_subscriptions_api_exposes_prune_in_days_for_finished_items(self):
        import datetime
        config = {'drama_calendar': {'remove_finished_after_days': 10}}
        drama_library.upsert_item(self.library, '老剧', source='manual', media_type='tv', status='finished')
        # 动态生成「4 天前」，避免写死日期跨天失效
        finished_at = (datetime.datetime.now() - datetime.timedelta(days=4)).strftime('%Y-%m-%d %H:%M:%S')
        self.library['items'][0]['finished_at'] = finished_at
        with patch.object(app_module, 'load_config', return_value=config), \
             patch.object(app_module.drama_library, 'load_library', return_value=self.library), \
             patch.object(app_module, '_watch_calendar_subscription_items', return_value=([], '')):
            result = self.client.get('/api/drama_calendar/subscriptions').get_json()
        item = result['items'][0]
        self.assertEqual(item['prune_in_days'], 6)


class EmbySubscriptionStateTest(unittest.TestCase):
    def setUp(self):
        self.card = {'media_type': 'tv', 'tmdb_id': 10, 'season': 2, 'total_episode': 4}
        self.series = {'Id': 'series', 'Type': 'Series', 'ProviderIds': {'Tmdb': '10'}}

    def test_actual_episodes_exclude_wrong_season_missing_and_duplicates(self):
        episodes = [
            {'Id': 'a', 'ParentIndexNumber': 2, 'IndexNumber': 1, 'IndexNumberEnd': 2},
            {'Id': 'b', 'ParentIndexNumber': 2, 'IndexNumber': 2},
            {'Id': 'c', 'ParentIndexNumber': 1, 'IndexNumber': 3},
            {'Id': 'd', 'ParentIndexNumber': 2, 'IndexNumber': 3, 'IsMissing': True},
            {'Id': 'e', 'ParentIndexNumber': 2, 'IndexNumber': 4, 'LocationType': 'Virtual'},
        ]
        request = Mock(side_effect=[(True, {'Items': [self.series], 'TotalRecordCount': 1}, ''), (True, {'Items': episodes, 'TotalRecordCount': 5}, '')])
        state = subscriptions.emby_library_status(request, 'http://emby', 'key', '', self.card)
        self.assertEqual(state['episodes'], [1, 2])
        self.assertEqual(state['state'], 'partial')
        self.assertEqual(request.call_args_list[0].args[2], '/Items')
        self.assertNotIn('UserId', request.call_args_list[1].kwargs['params'])

    def test_bulk_status_matches_via_single_library_fetch(self):
        items = [
            {'media_type': 'tv', 'tmdb_id': 10, 'season': 0, 'total_episode': 8, 'title': '剧集甲'},
            {'media_type': 'tv', 'tmdb_id': 0, 'season': 0, 'total_episode': 0, 'title': '剧集乙'},
            {'media_type': 'movie', 'tmdb_id': 0, 'title': '电影丙'},
        ]
        series = [
            {'Id': 's1', 'Type': 'Series', 'Name': '剧集甲', 'ProviderIds': {'Tmdb': '10'}},
            {'Id': 's2', 'Type': 'Series', 'Name': '剧集乙', 'ProviderIds': {}},
        ]
        episodes = [
            {'Id': 'e1', 'ParentIndexNumber': 1, 'IndexNumber': 1},
            {'Id': 'e2', 'ParentIndexNumber': 1, 'IndexNumber': 2},
        ]
        def fake_request(base, key, path, params=None, timeout=15):
            if path == '/Items' and params.get('IncludeItemTypes') == 'Series':
                return True, {'Items': series, 'TotalRecordCount': 2}, ''
            if path == '/Items' and params.get('IncludeItemTypes') == 'Movie':
                return True, {'Items': [], 'TotalRecordCount': 0}, ''
            if path == '/Shows/s1/Episodes':
                return True, {'Items': episodes, 'TotalRecordCount': 2}, ''
            if path == '/Shows/s2/Episodes':
                return True, {'Items': [], 'TotalRecordCount': 0}, ''
            raise AssertionError(f'unexpected {path}')
        states = subscriptions.emby_library_status_bulk(fake_request, 'http://emby', 'key', '', items)
        self.assertEqual(states['tv:10:0']['count'], 2)
        self.assertEqual(states['tv:10:0']['total'], 8)
        self.assertEqual(states['tv:10:0']['state'], 'partial')
        self.assertEqual(states['tv:0:0:剧集乙']['state'], 'none')
        self.assertEqual(states['movie:0:0:电影丙']['state'], 'none')

    def test_bulk_whole_series_count_over_total_uses_actual_count(self):
        """整剧模式：MP 单季订阅的季级总集数导致入库数>总数时，以实际入库数为准。"""
        items = [{'media_type': 'tv', 'tmdb_id': 10, 'season': 0, 'total_episode': 2, 'title': '剧集甲'}]
        series = [{'Id': 's1', 'Type': 'Series', 'Name': '剧集甲', 'ProviderIds': {'Tmdb': '10'}}]
        episodes = [
            {'Id': f'e{s}-{n}', 'ParentIndexNumber': s, 'IndexNumber': n}
            for s in (1, 2) for n in (1, 2)
        ]

        def fake_request(base, key, path, params=None, timeout=15):
            if path == '/Items' and (params or {}).get('IncludeItemTypes') == 'Series':
                return True, {'Items': series, 'TotalRecordCount': 1}, ''
            if path == '/Shows/s1/Episodes':
                return True, {'Items': episodes, 'TotalRecordCount': 4}, ''
            raise AssertionError(f'unexpected {path}')

        states = subscriptions.emby_library_status_bulk(fake_request, 'http://emby', 'key', '', items)
        state = states['tv:10:0']
        self.assertEqual(state['count'], 4)
        self.assertEqual(state['total'], 4)
        self.assertEqual(state['label'], 'Emby 4/4 集 · 已齐')

    def test_bulk_whole_series_total_filled_by_resolver(self):
        """多季整剧缺总集数时由 series_total_resolver 补 TMDB 全季总数：
        角标必须展示「入库/总集数」，不能只显示入库数；解析失败打 total_missing 防重查死循环。"""
        items = [
            {'media_type': 'tv', 'tmdb_id': 10, 'season': 0, 'total_episode': 0, 'title': '剧集甲'},
            {'media_type': 'tv', 'tmdb_id': 20, 'season': 0, 'total_episode': 0, 'title': '剧集乙'},
        ]
        series = [
            {'Id': 's1', 'Type': 'Series', 'Name': '剧集甲', 'ProviderIds': {'Tmdb': '10'}},
            {'Id': 's2', 'Type': 'Series', 'Name': '剧集乙', 'ProviderIds': {'Tmdb': '20'}},
        ]
        episodes = [
            {'Id': f'e{s}-{n}', 'ParentIndexNumber': s, 'IndexNumber': n}
            for s in (1, 2) for n in (1, 2)
        ]

        def fake_request(base, key, path, params=None, timeout=15):
            if path == '/Items' and (params or {}).get('IncludeItemTypes') == 'Series':
                return True, {'Items': series, 'TotalRecordCount': 2}, ''
            if path in ('/Shows/s1/Episodes', '/Shows/s2/Episodes'):
                return True, {'Items': episodes, 'TotalRecordCount': 4}, ''
            raise AssertionError(f'unexpected {path}')

        resolver = Mock(side_effect=lambda item: 48 if item.get('tmdb_id') == 10 else 0)
        states = subscriptions.emby_library_status_bulk(
            fake_request, 'http://emby', 'key', '', items, series_total_resolver=resolver)
        self.assertEqual(resolver.call_count, 2)
        self.assertEqual(states['tv:10:0']['label'], 'Emby 4/48 集')
        self.assertEqual(states['tv:10:0']['total'], 48)
        self.assertFalse(states['tv:10:0'].get('total_missing'))
        # resolver 查不到：保持旧展示但打 total_missing，端点据此不再反复重查
        self.assertEqual(states['tv:20:0']['label'], 'Emby 已入库 4 集')
        self.assertTrue(states['tv:20:0']['total_missing'])

    def test_bulk_season_card_not_touched_by_resolver(self):
        """单季卡片的季级总集数不被 resolver 覆盖。"""
        items = [{'media_type': 'tv', 'tmdb_id': 10, 'season': 2, 'total_episode': 22, 'title': '剧集甲'}]
        series = [{'Id': 's1', 'Type': 'Series', 'Name': '剧集甲', 'ProviderIds': {'Tmdb': '10'}}]
        episodes = [{'Id': 'e1', 'ParentIndexNumber': 2, 'IndexNumber': 1}]

        def fake_request(base, key, path, params=None, timeout=15):
            if path == '/Items' and (params or {}).get('IncludeItemTypes') == 'Series':
                return True, {'Items': series, 'TotalRecordCount': 1}, ''
            if path == '/Shows/s1/Episodes':
                return True, {'Items': episodes, 'TotalRecordCount': 1}, ''
            raise AssertionError(f'unexpected {path}')

        resolver = Mock(return_value=48)
        states = subscriptions.emby_library_status_bulk(
            fake_request, 'http://emby', 'key', '', items, series_total_resolver=resolver)
        resolver.assert_not_called()
        self.assertEqual(states['tv:10:2']['total'], 22)

    def test_bulk_movie_matches_via_full_library_sweep(self):
        """电影整批（>3 条）：大页全量扫一次本地匹配，全程不逐条 SearchTerm/按 ID 定向查。"""
        items = [
            {'media_type': 'movie', 'tmdb_id': 77, 'title': '电影甲'},
            {'media_type': 'movie', 'tmdb_id': 0, 'title': '电影乙'},
            {'media_type': 'movie', 'tmdb_id': 0, 'title': '电影丙'},
            {'media_type': 'movie', 'tmdb_id': 0, 'title': '电影丁'},
        ]
        movies = [
            {'Id': 'm1', 'Type': 'Movie', 'Name': '电影甲', 'ProviderIds': {'Tmdb': '77'}},
            {'Id': 'm2', 'Type': 'Movie', 'Name': '电影乙2', 'ProviderIds': {}},
        ]
        calls = []

        def fake_request(base, key, path, params=None, timeout=15):
            calls.append((path, dict(params or {})))
            params = params or {}
            if path == '/Items' and params.get('IncludeItemTypes') == 'Movie':
                return True, {'Items': movies, 'TotalRecordCount': 2}, ''
            raise AssertionError(f'unexpected {params}')

        states = subscriptions.emby_library_status_bulk(fake_request, 'http://emby', 'key', '', items)
        self.assertEqual(states['movie:77:0']['state'], 'complete')
        self.assertEqual(states['movie:0:0:电影乙']['state'], 'none')  # 标题归一化不等，不算命中
        # 全程没有逐条定向查询
        self.assertFalse(any('SearchTerm' in params or 'AnyProviderIdEquals' in params for _path, params in calls))
        # 大页扫描：Limit=500
        self.assertTrue(any(params.get('Limit') == '500' for _path, params in calls))

    def test_bulk_movie_small_batch_uses_targeted_lookup_not_sweep(self):
        """少量电影（≤3 条，如增量失效重查）直接逐条定向查，不为一部片扫全库。"""
        items = [{'media_type': 'movie', 'tmdb_id': 77, 'title': '电影甲'}]
        calls = []

        def fake_request(base, key, path, params=None, timeout=15):
            calls.append(dict(params or {}))
            params = params or {}
            if params.get('AnyProviderIdEquals') == 'tmdb.77':
                return True, {'Items': [{'Id': 'm1', 'Type': 'Movie', 'Name': '电影甲',
                                         'ProviderIds': {'Tmdb': '77'}}]}, ''
            return True, {'Items': [], 'TotalRecordCount': 0}, ''

        states = subscriptions.emby_library_status_bulk(fake_request, 'http://emby', 'key', '', items)
        self.assertEqual(states['movie:77:0']['state'], 'complete')
        # 没有发起 500/页的全量扫
        self.assertFalse(any(params.get('Limit') == '500' for params in calls))

    def test_bulk_movie_falls_back_to_targeted_lookup_when_sweep_fails(self):
        """电影全量扫失败时退回逐条定向查询，而不是整批 unknown。"""
        items = [
            {'media_type': 'movie', 'tmdb_id': 77, 'title': '电影甲'},
            {'media_type': 'movie', 'tmdb_id': 0, 'title': '电影乙'},
            {'media_type': 'movie', 'tmdb_id': 0, 'title': '电影丙'},
            {'media_type': 'movie', 'tmdb_id': 0, 'title': '电影丁'},
        ]

        def fake_request(base, key, path, params=None, timeout=15):
            params = params or {}
            if params.get('AnyProviderIdEquals') == 'tmdb.77':
                return True, {'Items': [{'Id': 'm1', 'Type': 'Movie', 'Name': '电影甲',
                                         'ProviderIds': {'Tmdb': '77'}}]}, ''
            if params.get('SearchTerm'):
                return True, {'Items': []}, ''
            # 全量扫（带 StartIndex/Limit=500）失败
            return False, None, 'boom'

        states = subscriptions.emby_library_status_bulk(fake_request, 'http://emby', 'key', '', items)
        self.assertEqual(states['movie:77:0']['state'], 'complete')

    def test_bulk_movie_lookup_failure_does_not_poison_tv(self):
        """电影定向查询失败只影响电影条目，剧集走独立的全量清单不受影响。"""
        items = [
            {'media_type': 'tv', 'tmdb_id': 10, 'season': 0, 'total_episode': 0, 'title': '剧集甲'},
            {'media_type': 'movie', 'tmdb_id': 88, 'title': '电影丙'},
        ]

        def fake_request(base, key, path, params=None, timeout=15):
            params = params or {}
            if path == '/Items' and params.get('IncludeItemTypes') == 'Series':
                return True, {'Items': [{'Id': 's1', 'Type': 'Series', 'Name': '剧集甲',
                                         'ProviderIds': {'Tmdb': '10'}}]}, ''
            if path == '/Shows/s1/Episodes':
                return True, {'Items': [{'ParentIndexNumber': 1, 'IndexNumber': 1}]}, ''
            if path == '/Items' and params.get('IncludeItemTypes') == 'Movie':
                return False, None, 'timeout'
            raise AssertionError(f'unexpected {path} {params}')

        states = subscriptions.emby_library_status_bulk(fake_request, 'http://emby', 'key', '', items)
        self.assertEqual(states['tv:10:0']['state'], 'partial')
        self.assertEqual(states['movie:88:0']['state'], 'none')

    def test_numbers_have_gap(self):
        from app.drama_subscriptions import _numbers_have_gap, _tv_numbers_have_gap
        self.assertFalse(_numbers_have_gap(set()))
        self.assertFalse(_numbers_have_gap({1, 2, 3}))
        self.assertFalse(_numbers_have_gap({1, 2, 3, 4, 5, 6}))  # 连续更到 6，无空洞
        self.assertFalse(_numbers_have_gap({1}))  # 单集
        self.assertTrue(_numbers_have_gap({1, 2, 3, 4, 5, 6, 9, 10}))  # 缺 7/8 但更到 10
        self.assertTrue(_numbers_have_gap({2, 3}))  # 缺 1
        # 整剧多季：S1 完整、S2 有空洞
        self.assertTrue(_tv_numbers_have_gap({(1, 1), (1, 2), (1, 3), (2, 1), (2, 3)}, True))
        self.assertFalse(_tv_numbers_have_gap({(1, 1), (1, 2), (1, 3), (2, 1), (2, 2)}, True))

    def test_bulk_gap_suspect_flagged_for_mid_gap(self):
        """嫁金钗场景：E01~E06 + E09~E20（缺 E07/E08）→ gap_suspect=True；
        连续无空洞 → False。"""
        items = [{'media_type': 'tv', 'tmdb_id': 300146, 'season': 0, 'total_episode': 30, 'title': '嫁金钗'}]
        series = [{'Id': 's1', 'Type': 'Series', 'Name': '嫁金钗', 'ProviderIds': {'Tmdb': '300146'}}]
        gap_episodes = [
            {'Id': f'e{n}', 'ParentIndexNumber': 1, 'IndexNumber': n,
             'Path': f'/media/电视剧/国产剧/嫁金钗/S01E{n:02d}.strm'}
            for n in [1, 2, 3, 4, 5, 6, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20]
        ]

        def fake_request(base, key, path, params=None, timeout=15):
            if path == '/Items' and (params or {}).get('IncludeItemTypes') == 'Series':
                return True, {'Items': series, 'TotalRecordCount': 1}, ''
            if path == '/Shows/s1/Episodes':
                return True, {'Items': gap_episodes, 'TotalRecordCount': 18}, ''
            raise AssertionError(f'unexpected {path}')

        states = subscriptions.emby_library_status_bulk(
            fake_request, 'http://emby', 'key', '', items, path_prefixes=['/media/电视剧'])
        st = states['tv:300146:0']
        self.assertEqual(st['count'], 18)
        self.assertEqual(st['state'], 'partial')
        self.assertTrue(st['gap_suspect'])

        # 连续 1..20 无空洞
        full_episodes = [
            {'Id': f'e{n}', 'ParentIndexNumber': 1, 'IndexNumber': n,
             'Path': f'/media/电视剧/国产剧/嫁金钗/S01E{n:02d}.strm'}
            for n in range(1, 21)
        ]

        def fake_request2(base, key, path, params=None, timeout=15):
            if path == '/Items' and (params or {}).get('IncludeItemTypes') == 'Series':
                return True, {'Items': series, 'TotalRecordCount': 1}, ''
            if path == '/Shows/s1/Episodes':
                return True, {'Items': full_episodes, 'TotalRecordCount': 20}, ''
            raise AssertionError(f'unexpected {path}')

        states2 = subscriptions.emby_library_status_bulk(
            fake_request2, 'http://emby', 'key', '', items, path_prefixes=['/media/电视剧'])
        self.assertFalse(states2['tv:300146:0']['gap_suspect'])

    def test_gap_recheck_dedup(self):
        """集号空洞复核：同一缓存键只安排一次（去重），防真实缺集反复空转。"""
        app_module._EMBY_GAP_RECHECKED.clear()
        threads = []
        item = {'media_type': 'tv', 'tmdb_id': 1}
        ck = ('emby-library', 'sig', 'tv:1:0')
        ck2 = ('emby-library', 'sig', 'tv:2:0')
        with patch.object(app_module.time, 'sleep'), \
             patch.object(app_module.threading, 'Thread',
                          side_effect=lambda **kw: (threads.append(kw) or Mock())):
            app_module._schedule_gap_recheck('http://emby', 'k', '', item, 'tv:1:0', ck, '', 'zh-CN')
            app_module._schedule_gap_recheck('http://emby', 'k', '', item, 'tv:1:0', ck, '', 'zh-CN')  # 去重跳过
            app_module._schedule_gap_recheck('http://emby', 'k', '', item, 'tv:2:0', ck2, '', 'zh-CN')
        self.assertEqual(len(threads), 2)  # 两次不同 key 各起一个线程，重复的第二次跳过
        self.assertEqual(threads[0]['name'], 'emby-gap-recheck')
        app_module._EMBY_GAP_RECHECKED.clear()

    def test_targeted_invalidation_maps_emby_items_to_library_keys(self):
        """新入库条目映射角标键：单集按 SeriesName 归一化命中名单（集级 TMDB ID 不可用），
        不在名单的条目不产生失效目标。"""
        library = {'version': 1, 'updated_at': '', 'items': []}
        drama_library.upsert_item(library, '青之芦苇', source='manual', media_type='tv', tmdbid=100)
        drama_library.upsert_item(library, '某电影', source='manual', media_type='movie')
        with patch.object(app_module.drama_library, 'load_library', return_value=library):
            keys = app_module._drama_library_keys_for_emby_items([
                {'Type': 'Episode', 'SeriesName': '青之芦苇', 'ProviderIds': {'Tmdb': '99999'}},
                {'Type': 'Movie', 'Name': '不在名单的电影', 'ProviderIds': {'Tmdb': '555'}},
                {'Type': 'Movie', 'Name': '某电影', 'ProviderIds': {}},
            ])
        self.assertEqual(keys, {'tv:100:0', 'movie:0:0:某电影'})

    def test_errors_are_unknown_not_empty(self):
        request = Mock(side_effect=[(True, {'Items': [self.series]}, ''), (False, {}, 'timeout')])
        state = subscriptions.emby_library_status(request, 'http://emby', 'key', 'user', self.card)
        self.assertEqual(state['state'], 'unknown')
        self.assertEqual(request.call_args_list[0].args[2], '/Users/user/Items')

    def test_conflicting_provider_id_is_not_a_match(self):
        request = Mock(return_value=(True, {'Items': [{**self.series, 'ProviderIds': {'Tmdb': '99'}}]}, ''))
        state = subscriptions.emby_library_status(request, 'http://emby', 'key', '', self.card)
        self.assertEqual(state['state'], 'none')
        self.assertEqual(request.call_count, 1)

    def test_noncontiguous_episodes_do_not_mark_season_complete(self):
        episodes = [{'Id': str(i), 'ParentIndexNumber': 2, 'IndexNumber': i} for i in [1, 2, 4, 5]]
        request = Mock(side_effect=[(True, {'Items': [self.series]}, ''), (True, {'Items': episodes}, '')])
        state = subscriptions.emby_library_status(request, 'http://emby', 'key', '', self.card)
        self.assertEqual(state['state'], 'partial')
        self.assertEqual(app_module._watch_calendar_library_meta({'total_episode': 4, 'completed_episode': 4, '_library_known': True, '_library_episode_numbers': [1, 2, 4, 5]}, [3])['state'], 'none')
        self.assertEqual(app_module._watch_calendar_library_meta({'total_episode': 4, 'completed_episode': 4, '_library_known': True, '_library_episode_numbers': []}, [1])['state'], 'none')

    def test_movie_presence_and_failed_requests(self):
        card = {'media_type': 'movie', 'tmdb_id': 10}
        request = Mock(return_value=(True, {'Items': [{'Id': 'movie', 'Type': 'Movie', 'ProviderIds': {'Tmdb': '10'}}]}, ''))
        self.assertEqual(subscriptions.emby_library_status(request, 'http://emby', 'key', '', card)['state'], 'complete')
        request.return_value = (False, {}, 'offline')
        self.assertEqual(subscriptions.emby_library_status(request, 'http://emby', 'key', '', card)['state'], 'unknown')

    def test_status_cache_refresh_and_no_automatic_user_selection(self):
        app_module._DRAMA_SUBSCRIPTIONS_CACHE.clear()
        app_module._DRAMA_MISC_CACHE.clear()
        config = {'drama_calendar': {'emby_gap_fill': {'base_url': 'http://emby', 'api_key': 'key'}}}
        first = {'state': 'partial', 'episodes': [1], 'count': 1, 'label': 'Emby 1/4 集'}
        second = {'state': 'partial', 'episodes': [1, 3], 'count': 2, 'label': 'Emby 2/4 集'}
        with patch.object(subscriptions, 'emby_library_status', side_effect=[first, second]) as fetch, patch.object(app_module, '_emby_resolve_user_id') as resolve:
            a = app_module._drama_emby_library_states(config, [self.card])
            b = app_module._drama_emby_library_states(config, [self.card])
            c = app_module._drama_emby_library_states(config, [self.card], force_refresh=True)
        self.assertEqual(a, b)
        self.assertEqual(c['tv:10:2']['episodes'], [1, 3])
        self.assertEqual(fetch.call_count, 2)
        resolve.assert_not_called()

    def test_queue_emby_badge_refresh_all_enqueues_full_refresh(self):
        """调度后全量角标刷新：库内 tv/movie 条目全部入队，force=True。"""
        config = {'drama_calendar': {
            'emby_gap_fill': {'base_url': 'http://emby', 'api_key': 'key'},
            'tmdb_api_key': 'tmdb-key', 'tmdb_language': 'zh-CN'}}
        items_by_key = {
            'tv:10:0': {'media_type': 'tv', 'tmdb_id': 10, 'season': 0, 'total_episode': 0, 'title': '剧集甲'},
            'movie:20:0': {'media_type': 'movie', 'tmdb_id': 20, 'season': 0, 'total_episode': 0, 'title': '电影乙'},
        }
        with patch.object(app_module, 'load_config', return_value=config), \
             patch.object(app_module, '_load_drama_poster_disk_cache'), \
             patch.object(app_module, '_drama_library_items_by_library_key', return_value=items_by_key), \
             patch.object(app_module, '_queue_emby_status_prefetch', return_value=True) as queue_prefetch, \
             patch.object(app_module, '_append_drama_calendar_log'):
            count = app_module._queue_emby_badge_refresh_all(force=True)
        self.assertEqual(count, 2)
        self.assertTrue(queue_prefetch.call_args.kwargs.get('force') or queue_prefetch.call_args.args[4])
        queued_entries = queue_prefetch.call_args.args[3]
        self.assertEqual(sorted(e[1] for e in queued_entries), ['movie:20:0', 'tv:10:0'])
        self.assertEqual(queue_prefetch.call_args.kwargs['tmdb_api_key'], 'tmdb-key')

    def test_queue_emby_badge_refresh_all_skips_when_emby_unconfigured(self):
        config = {'drama_calendar': {'emby_gap_fill': {'base_url': '', 'api_key': ''}}}
        with patch.object(app_module, 'load_config', return_value=config), \
             patch.object(app_module, '_queue_emby_status_prefetch') as queue_prefetch:
            self.assertEqual(app_module._queue_emby_badge_refresh_all(), 0)
        queue_prefetch.assert_not_called()

    def test_status_endpoint_requires_auth_and_valid_list(self):
        client = app_module.app.test_client()
        self.assertEqual(client.post('/api/drama_calendar/library_status', json={'items': []}).status_code, 302)
        with client.session_transaction() as session:
            session['logged_in'] = True
        self.assertEqual(client.post('/api/drama_calendar/library_status', json={'items': [None]}).status_code, 400)
        config = {'drama_calendar': {'emby_gap_fill': {'base_url': 'http://emby', 'api_key': 'key'}}}
        app_module._DRAMA_SUBSCRIPTIONS_CACHE.clear()
        app_module._DRAMA_MISC_CACHE.clear()
        # 页面接口纯缓存读：无缓存回「等待调度自动刷新」，绝不触发 Emby 查询
        with patch.object(app_module, 'load_config', return_value=config), patch.object(app_module, '_queue_emby_status_prefetch', return_value=True) as queue_prefetch:
            result = client.post('/api/drama_calendar/library_status', json={'items': [self.card], 'refresh': True})
            self.assertEqual(result.status_code, 200)
            data = result.get_json()
            self.assertEqual(data['states']['tv:10:2']['state'], 'unknown')
            self.assertEqual(data['states']['tv:10:2']['label'], '等待调度自动刷新')
            self.assertEqual(data['pending'], 0)
            queue_prefetch.assert_not_called()
        app_module._DRAMA_SUBSCRIPTIONS_CACHE.clear()
        app_module._DRAMA_MISC_CACHE.clear()

    def test_force_refresh_serves_cached_value_and_requeries(self):
        """手动刷新同样纯读缓存：回旧角标，不触发后台重查（查询只在调度时进行）。"""
        app_module._DRAMA_SUBSCRIPTIONS_CACHE.clear()
        app_module._DRAMA_MISC_CACHE.clear()
        app_module._DRAMA_POSTER_CACHE_LOADED = True
        config = {'drama_calendar': {'emby_gap_fill': {'base_url': 'http://emby', 'api_key': 'key'}}}
        signature = app_module.hashlib.sha256(
            app_module.json.dumps(['http://emby', 'key', None, '']).encode()).hexdigest()
        key = app_module.drama_subscriptions.library_key(self.card)
        app_module._cache_set(app_module._DRAMA_SUBSCRIPTIONS_CACHE,
                              app_module._DRAMA_SUBSCRIPTIONS_CACHE_LOCK,
                              ('emby-library', signature, key),
                              {'state': 'complete', 'label': 'Emby 4/4 集 · 已齐', 'episodes': [1, 2, 3, 4],
                               'count': 4, 'total': 4}, ttl=7 * 24 * 3600)
        client = app_module.app.test_client()
        with client.session_transaction() as session:
            session['logged_in'] = True
        with patch.object(app_module, 'load_config', return_value=config), \
             patch.object(app_module, '_queue_emby_status_prefetch', return_value=True) as queue_prefetch:
            result = client.post('/api/drama_calendar/library_status', json={'items': [self.card], 'refresh': True})
        data = result.get_json()
        self.assertEqual(data['states'][key]['label'], 'Emby 4/4 集 · 已齐')
        self.assertEqual(data['pending'], 0)
        queue_prefetch.assert_not_called()
        app_module._DRAMA_SUBSCRIPTIONS_CACHE.clear()
        app_module._DRAMA_MISC_CACHE.clear()

    def test_list_endpoint_embeds_cached_library_status(self):
        """海报墙列表接口把已缓存的 Emby 角标随 items 下发：
        切页回来首次渲染就有旧值，不整屏闪「查询中」。"""
        app_module._DRAMA_SUBSCRIPTIONS_CACHE.clear()
        app_module._DRAMA_MISC_CACHE.clear()
        app_module._DRAMA_POSTER_CACHE_LOADED = True
        config = {'drama_calendar': {'emby_gap_fill': {'base_url': 'http://emby', 'api_key': 'key'}}}
        signature = app_module.hashlib.sha256(
            app_module.json.dumps(['http://emby', 'key', None, '']).encode()).hexdigest()
        app_module._cache_set(app_module._DRAMA_SUBSCRIPTIONS_CACHE,
                              app_module._DRAMA_SUBSCRIPTIONS_CACHE_LOCK,
                              ('emby-library', signature, 'tv:10:0'),
                              {'state': 'partial', 'label': 'Emby 2/12 集', 'episodes': [1, 2],
                               'count': 2, 'total': 12}, ttl=7 * 24 * 3600)
        merged = {'items': [{'title': '剧集甲', 'tmdbid': 10, 'media_type': 'tv', 'category': 'tv',
                             'year': '2024', 'aliases': [], 'sources': ['calendar'],
                             'source_labels': ['追剧日历'], 'status': 'ongoing'}],
                  'source_tags': []}
        client = app_module.app.test_client()
        with client.session_transaction() as session:
            session['logged_in'] = True
        with patch.object(app_module, 'load_config', return_value=config), \
             patch.object(app_module, '_build_drama_library_merged_view', return_value=merged), \
             patch.object(app_module, '_moviepilot_subscription_cards_cached', return_value=[]):
            result = client.get('/api/drama_calendar/subscriptions')
        self.assertEqual(result.status_code, 200)
        data = result.get_json()
        self.assertEqual(data['items'][0]['library']['label'], 'Emby 2/12 集')
        app_module._DRAMA_SUBSCRIPTIONS_CACHE.clear()
        app_module._DRAMA_MISC_CACHE.clear()
        """stale-while-revalidate：Emby 新入库靶向失效不再删缓存——旧值继续展示，
        条目被打 stale 标记并触发后台重查（在播剧每天来新集也不再闪「查询中」）。"""
        app_module._DRAMA_SUBSCRIPTIONS_CACHE.clear()
        app_module._DRAMA_MISC_CACHE.clear()
        config = {'drama_calendar': {'emby_gap_fill': {'base_url': 'http://emby', 'api_key': 'key'}}}
        signature = app_module.hashlib.sha256(
            app_module.json.dumps(['http://emby', 'key', None, '']).encode()).hexdigest()
        cache_key = ('emby-library', signature, 'tv:100:0')
        good_value = {'state': 'partial', 'episodes': [1], 'count': 1, 'label': 'Emby 1/12 集'}
        app_module._cache_set(app_module._DRAMA_SUBSCRIPTIONS_CACHE,
                              app_module._DRAMA_SUBSCRIPTIONS_CACHE_LOCK,
                              cache_key, dict(good_value), ttl=7 * 24 * 3600)
        with patch.object(app_module, '_drama_library_keys_for_emby_items', return_value={'tv:100:0'}), \
             patch.object(app_module, 'load_config', return_value=config), \
             patch.object(app_module, '_drama_library_items_by_library_key',
                          return_value={'tv:100:0': {'media_type': 'tv', 'tmdb_id': 100, 'season': 0,
                                                     'total_episode': 0, 'title': '在播剧'}}), \
             patch.object(app_module, '_queue_emby_status_prefetch', return_value=True) as queue_prefetch, \
             patch.object(app_module, '_mark_drama_status_cache_dirty'), \
             patch.object(app_module, '_append_drama_calendar_log'):
            app_module._invalidate_emby_library_status_cache(
                [{'Type': 'Episode', 'SeriesName': '在播剧', 'ProviderIds': {}}])
        # 旧值仍在（页面继续显示已有集数角标），只被打过期标记
        cached = app_module._cache_get(app_module._DRAMA_SUBSCRIPTIONS_CACHE,
                                       app_module._DRAMA_SUBSCRIPTIONS_CACHE_LOCK, cache_key, 300)
        self.assertEqual(cached, good_value)
        self.assertTrue(app_module._DRAMA_SUBSCRIPTIONS_CACHE[cache_key].get('stale'))
        # 后台重查已触发
        self.assertEqual(queue_prefetch.call_count, 1)
        queued_entries = queue_prefetch.call_args.args[3]
        self.assertEqual([e[1] for e in queued_entries], ['tv:100:0'])
        # 新结果覆盖后 stale 标记消失
        app_module._cache_set(app_module._DRAMA_SUBSCRIPTIONS_CACHE,
                              app_module._DRAMA_SUBSCRIPTIONS_CACHE_LOCK,
                              cache_key, {'state': 'partial', 'episodes': [1, 2], 'count': 2,
                                          'label': 'Emby 2/12 集'}, ttl=7 * 24 * 3600)
        self.assertFalse(app_module._DRAMA_SUBSCRIPTIONS_CACHE[cache_key].get('stale'))
        app_module._DRAMA_SUBSCRIPTIONS_CACHE.clear()
        app_module._DRAMA_MISC_CACHE.clear()

    def test_status_endpoint_serves_stale_value_and_requeues(self):
        """端点命中 stale 缓存：照常返回旧值（不回「查询中」），但不触发重查——
        重查只由调度自动跑完一轮后的全量刷新负责。"""
        app_module._DRAMA_SUBSCRIPTIONS_CACHE.clear()
        app_module._DRAMA_MISC_CACHE.clear()
        app_module._DRAMA_POSTER_CACHE_LOADED = True  # 不读磁盘缓存
        config = {'drama_calendar': {'emby_gap_fill': {'base_url': 'http://emby', 'api_key': 'key'}}}
        signature = app_module.hashlib.sha256(
            app_module.json.dumps(['http://emby', 'key', None, '']).encode()).hexdigest()
        key = app_module.drama_subscriptions.library_key(self.card)
        cache_key = ('emby-library', signature, key)
        stale_value = {'state': 'partial', 'episodes': [1], 'count': 1, 'label': 'Emby 1/4 集'}
        app_module._cache_set(app_module._DRAMA_SUBSCRIPTIONS_CACHE,
                              app_module._DRAMA_SUBSCRIPTIONS_CACHE_LOCK,
                              cache_key, dict(stale_value), ttl=7 * 24 * 3600)
        app_module._DRAMA_SUBSCRIPTIONS_CACHE[cache_key]['stale'] = True
        client = app_module.app.test_client()
        with client.session_transaction() as session:
            session['logged_in'] = True
        with patch.object(app_module, 'load_config', return_value=config), \
             patch.object(app_module, '_queue_emby_status_prefetch', return_value=True) as queue_prefetch:
            result = client.post('/api/drama_calendar/library_status', json={'items': [self.card]})
        data = result.get_json()
        # 旧值照常返回，不回 loading 占位
        self.assertEqual(data['states'][key]['label'], 'Emby 1/4 集')
        self.assertEqual(data['pending'], 0)
        queue_prefetch.assert_not_called()
        app_module._DRAMA_SUBSCRIPTIONS_CACHE.clear()
        app_module._DRAMA_MISC_CACHE.clear()


def test_misc_cache_writes_do_not_evict_emby_badges():
    """回归：MP 卡片(max_items=8)/TMDB 搜索(max_items=256)等杂项缓存与角标缓存共享 dict 时，
    _cache_set 超限按 ts 全局裁剪会把 badge 整体裁掉（页面集数角标全灭事故）。
    杂项必须走独立的 _DRAMA_MISC_CACHE。"""
    import app.app as A

    A._DRAMA_SUBSCRIPTIONS_CACHE.clear()
    A._DRAMA_MISC_CACHE.clear()
    try:
        for i in range(108):
            A._cache_set(A._DRAMA_SUBSCRIPTIONS_CACHE, A._DRAMA_SUBSCRIPTIONS_CACHE_LOCK,
                         ('emby-library', 'sig', f'tv:{i}:0'),
                         {'state': 'complete', 'count': 8, 'total': 12},
                         max_items=2048, ttl=7 * 24 * 3600)
        A._cache_set(A._DRAMA_MISC_CACHE, A._DRAMA_MISC_CACHE_LOCK,
                     ('mp-sub-cards', 'sig'), [], max_items=8, ttl=300)
        for i in range(300):
            A._cache_set(A._DRAMA_MISC_CACHE, A._DRAMA_MISC_CACHE_LOCK,
                         ('tmdb-search', f'q{i}'), [], max_items=256, ttl=3600)
        badge_left = sum(1 for k in A._DRAMA_SUBSCRIPTIONS_CACHE if k[0] == 'emby-library')
        assert badge_left == 108
        assert len(A._DRAMA_MISC_CACHE) <= 256
    finally:
        A._DRAMA_SUBSCRIPTIONS_CACHE.clear()
        A._DRAMA_MISC_CACHE.clear()


def test_mp_cards_and_tmdb_search_use_misc_cache_dict():
    """mp-sub-cards / tmdb-search 键不允许再写进 _DRAMA_SUBSCRIPTIONS_CACHE。"""
    import inspect
    import app.app as A

    src = inspect.getsource(A._moviepilot_subscription_cards_cached)
    assert '_DRAMA_MISC_CACHE' in src
    assert '_DRAMA_SUBSCRIPTIONS_CACHE' not in src
