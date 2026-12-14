# Hatena Blog migration

These nine articles retain their original publication dates.
The Navidrome article is translated from Japanese into English; its commands and configuration examples are unchanged.
Their internal links now point to the corresponding pages on this site.

| Original Hatena URL | New path |
| --- | --- |
| https://laughingman7743.hatenablog.com/entry/2026/09/26/234714 | `/posts/flink-connector-gcp-1-1-0/` |
| https://laughingman7743.hatenablog.com/entry/2026/09/06/123117 | `/posts/flink-connector-gcp-cloud-tasks/` |
| https://laughingman7743.hatenablog.com/entry/2026/09/05/163307 | `/posts/flink-connector-gcp-bigtable/` |
| https://laughingman7743.hatenablog.com/entry/2026/09/04/001631 | `/posts/flink-connector-gcp-spanner/` |
| https://laughingman7743.hatenablog.com/entry/2026/09/03/001309 | `/posts/flink-connector-gcp-pubsub/` |
| https://laughingman7743.hatenablog.com/entry/2026/09/02/001129 | `/posts/flink-connector-gcp-bigquery/` |
| https://laughingman7743.hatenablog.com/entry/2026/08/31/190604 | `/posts/flink-connector-gcp-1-0-0/` |
| https://laughingman7743.hatenablog.com/entry/2026/08/03/225426 | `/posts/pyathena-sql-injection-cve-2026-65321/` |
| https://laughingman7743.hatenablog.com/entry/2023/09/20/160720 | `/posts/navidrome-s3fs/` |

## Hatena articles

Hatena Blog cannot send HTTP redirects, so each Hatena article body now holds a short English notice and a JavaScript redirect to its new URL.
Readers who follow an existing link land on the new page, and Google treats the script as a redirect when it renders the page.
The Navidrome article uses the same English notice because its new page is the English translation.
In Hatena's Markdown mode, the body for the Flink 1.1.0 article looks like this:

```markdown
This article has moved to [https://blog.laughingman7743.org/posts/flink-connector-gcp-1-1-0/](https://blog.laughingman7743.org/posts/flink-connector-gcp-1-1-0/).

<script>location.replace("https://blog.laughingman7743.org/posts/flink-connector-gcp-1-1-0/");</script>
```

Keep the blank line before the `<script>` tag so that Markdown does not wrap it in the notice paragraph.
All nine articles were updated on 2026-12-14, and the redirect was confirmed in a browser.

## Retiring the Hatena articles

Leave the redirects in place until Google search results show the new URLs instead of the Hatena ones.
Check with a `site:laughingman7743.hatenablog.com` search every few months.
Once the Hatena articles no longer appear, change them to drafts and keep only the Hatena article that announces the move to this blog.
