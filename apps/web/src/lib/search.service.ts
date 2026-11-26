import { Redis, type SearchIndex, s } from "@upstash/redis";
import { eq } from "drizzle-orm";
import { db } from "@/db";
import { theme, user } from "@/db/schema";
import type { ThemeData } from "@/lib/theme";

const INDEX_NAME = "themes";
const KEY_PREFIX = "theme:";

// name and description are HYBRID fields: full-text searchable, and Redis
// Search also embeds them server-side so they can be searched by meaning.
const themeSchema = s.object({
  name: s.hybrid(),
  description: s.hybrid(),
  author: s.string(),
  provider: s.keyword(),
  tags: s.string(),
  colors: s.string(),
  downloads: s.number(),
  likes: s.number(),
});

type ThemeDocument = {
  name: string;
  description: string;
  author: string;
  provider: string;
  tags: string;
  colors: string;
  downloads: number;
  likes: number;
  createdAt: string;
  rawTheme?: string;
  colorMap?: string;
};

class SearchService {
  private redis: Redis;
  private index: SearchIndex<typeof themeSchema>;
  private indexReady: Promise<unknown> | null = null;

  constructor(url: string, token: string) {
    this.redis = new Redis({ url, token });
    this.index = this.redis.search.index({
      name: INDEX_NAME,
      schema: themeSchema,
    });
  }

  // Creates the index on first write. existsOk makes this a no-op when the
  // index already exists with the same schema.
  private ensureIndex() {
    if (!this.indexReady) {
      this.indexReady = this.redis.search
        .createIndex({
          name: INDEX_NAME,
          dataType: "json",
          prefix: KEY_PREFIX,
          schema: themeSchema,
          existsOk: true,
        })
        .catch((error) => {
          this.indexReady = null;
          throw error;
        });
    }
    return this.indexReady;
  }

  async upsertThemes(themes: ThemeData[]) {
    await this.ensureIndex();

    const documents = themes.map((theme) => ({
      id: theme.id,
      doc: {
        name: theme.name,
        description: theme.description,
        author: theme.author || "",
        provider: theme.provider,
        tags: (theme.tags || []).join(" "),
        colors: Object.entries(theme.colors || {})
          .map(([key, value]) => `${key}:${value}`)
          .join(" "),
        downloads: theme.downloads || 0,
        likes: theme.likes || 0,
        createdAt: theme.createdAt || "",
        rawTheme: JSON.stringify(theme.rawTheme),
        colorMap: JSON.stringify(theme.colors),
      } satisfies ThemeDocument,
    }));

    const batchSize = 100;
    const batches = [];

    for (let i = 0; i < documents.length; i += batchSize) {
      batches.push(documents.slice(i, i + batchSize));
    }

    const results = [];
    for (const batch of batches) {
      try {
        const pipeline = this.redis.pipeline();
        for (const { id, doc } of batch) {
          pipeline.json.set(`${KEY_PREFIX}${id}`, "$", doc);
        }
        const result = await pipeline.exec();
        results.push(result);
        console.log(`Uploaded batch of ${batch.length} themes`);
      } catch (error) {
        console.error(`Error uploading batch:`, error);
      }
    }

    return results;
  }

  async searchThemes(query: string, limit = 20) {
    if (!query.trim()) {
      return [];
    }

    try {
      // Hybrid search: merge a full-text match on the text fields with a
      // semantic match on the name and description.
      const searchResults =
        (await this.index.query({
          filter: {
            $rrf: {
              retrievers: [
                {
                  $should: [
                    { name: query },
                    { description: query },
                    { tags: query },
                    { author: query },
                    { colors: query },
                  ],
                },
                { $ann: { field: "name", query } },
                { $ann: { field: "description", query } },
              ],
            },
          },
          limit,
        })) ?? [];

      const themes = searchResults
        .map((result) => {
          try {
            const doc = result.data as ThemeDocument;
            const theme: ThemeData = {
              id: result.key.slice(KEY_PREFIX.length),
              name: String(doc.name || ""),
              description: String(doc.description || ""),
              author: String(doc.author || ""),
              provider: String(doc.provider || "") as
                | "tweakcn"
                | "rayso"
                | "tinte",
              tags: doc.tags ? String(doc.tags).split(" ") : [],
              downloads: Number(doc.downloads) || 0,
              likes: Number(doc.likes) || 0,
              installs: 0,
              createdAt: String(doc.createdAt || ""),
              colors: doc.colorMap ? JSON.parse(doc.colorMap) : {},
              rawTheme: doc.rawTheme ? JSON.parse(doc.rawTheme) : undefined,
            };
            return theme;
          } catch (error) {
            console.error("Error parsing theme result:", error);
            return null;
          }
        })
        .filter(Boolean) as ThemeData[];

      // Fetch user data for themes that come from the database
      const themesWithUsers = await Promise.all(
        themes.map(async (themeData) => {
          try {
            // Only fetch user data for tinte provider themes (user-created themes)
            if (themeData.provider === "tinte") {
              const dbTheme = await db
                .select({
                  theme: theme,
                  user: {
                    id: user.id,
                    name: user.name,
                    email: user.email,
                    image: user.image,
                  },
                })
                .from(theme)
                .leftJoin(user, eq(theme.user_id, user.id))
                .where(eq(theme.id, themeData.id))
                .limit(1);

              if (dbTheme.length > 0 && dbTheme[0].user) {
                return {
                  ...themeData,
                  user: dbTheme[0].user,
                };
              }
            }

            return themeData;
          } catch (error) {
            console.error(
              "Error fetching user data for theme:",
              themeData.id,
              error,
            );
            return themeData;
          }
        }),
      );

      return themesWithUsers;
    } catch (error) {
      console.error("Search error:", error);
      return [];
    }
  }

  async getUploadedThemeCount(): Promise<number> {
    try {
      // Every indexed theme has a numeric downloads field
      const { count } = await this.index.count({
        filter: { downloads: { $gte: 0 } },
      });
      return count;
    } catch (error) {
      console.error("Error getting uploaded theme count:", error);
      return 0;
    }
  }

  async getRemainingThemes(allThemes: ThemeData[]): Promise<ThemeData[]> {
    // Since we hit the 10,000 write limit after 100 batches,
    // we know the first 10,000 themes were uploaded successfully
    const UPLOADED_COUNT = 10000;

    if (allThemes.length <= UPLOADED_COUNT) {
      console.log("All themes appear to be uploaded already");
      return [];
    }

    // Return themes starting from index 10,000 onwards
    const remainingThemes = allThemes.slice(UPLOADED_COUNT);

    console.log(`Total themes: ${allThemes.length}`);
    console.log(`Already uploaded: ${UPLOADED_COUNT}`);
    console.log(`Remaining to upload: ${remainingThemes.length}`);

    return remainingThemes;
  }

  async resumeUpload(allThemes: ThemeData[]) {
    const remainingThemes = await this.getRemainingThemes(allThemes);

    if (remainingThemes.length === 0) {
      console.log("No remaining themes found. Upload is complete!");
      return { success: true, uploaded: 0, message: "Upload already complete" };
    }

    console.log(
      `Resuming upload for ${remainingThemes.length} remaining themes...`,
    );

    const results = await this.upsertThemes(remainingThemes);

    return {
      success: true,
      uploaded: remainingThemes.length,
      batches: results.length,
      message: `Successfully uploaded ${remainingThemes.length} remaining themes`,
    };
  }

  async deleteTheme(themeId: string) {
    // Delete a single theme from search index
    try {
      await this.redis.del(`${KEY_PREFIX}${themeId}`);
      console.log(`Theme ${themeId} deleted from search index`);
    } catch (error) {
      console.error(`Error deleting theme ${themeId}:`, error);
    }
  }

  async deleteAllThemes() {
    // This is for cleanup/reset purposes
    try {
      // Deleting the theme keys removes them from the index
      let cursor = "0";
      do {
        const [next, keys] = await this.redis.scan(cursor, {
          match: `${KEY_PREFIX}*`,
          count: 1000,
        });
        cursor = String(next);
        if (keys.length > 0) {
          await this.redis.del(...keys);
        }
      } while (cursor !== "0");
      console.log("All themes deleted from search index");
    } catch (error) {
      console.error("Error deleting themes:", error);
    }
  }
}

let _searchService: SearchService | null = null;

function getSearchService(): SearchService {
  if (!_searchService) {
    const url = process.env.UPSTASH_REDIS_REST_URL;
    const token = process.env.UPSTASH_REDIS_REST_TOKEN;
    if (!url || !token) {
      throw new Error(
        "UPSTASH_REDIS_REST_URL and UPSTASH_REDIS_REST_TOKEN are required",
      );
    }
    _searchService = new SearchService(url, token);
  }
  return _searchService;
}

export const searchService = new Proxy({} as SearchService, {
  get(_, prop) {
    const service = getSearchService();
    const value = (service as unknown as Record<string, unknown>)[
      prop as string
    ];
    // Bind methods to the real instance so state they set (the cached
    // index creation) lands on it, not on the proxy target.
    return typeof value === "function" ? value.bind(service) : value;
  },
});
