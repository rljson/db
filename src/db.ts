// @license
// Copyright (c) 2025 Rljson
//
// Use of this source code is governed by terms that can be
// found in the LICENSE file in the root of this package.

import { rmhsh } from '@rljson/hash';
import { Io, IoMem } from '@rljson/io';
import { Json, JsonValue } from '@rljson/json';
import {
  Cake,
  CakesTable,
  ComponentRef,
  ComponentsTable,
  Conflict,
  ConflictCallback,
  ContentType,
  Edit,
  EditHistory,
  EditHistoryTable,
  EditsTable,
  getTimeIdTimestamp,
  HistoryContext,
  historyContextColumns,
  historyContextOf,
  InsertHistoryRow,
  InsertHistoryTimeId,
  isEmptyHistoryContext,
  validateHistoryContext,
  isTimeId,
  Layer,
  LayersTable,
  MultiEdit,
  MultiEditsTable,
  Ref,
  Rljson,
  Route,
  RouteSegment,
  SliceId,
  SliceIds,
  TableType,
  Tree,
  treeFromObject,
} from '@rljson/rljson';

import {
  Controller,
  ControllerChildProperty,
  ControllerRefs,
  ControllerRunFn,
  createController,
} from './controller/controller.ts';
import { SliceIdController } from './controller/slice-id-controller.ts';
import { TreeController } from './controller/tree-controller.ts';
import { Core } from './core.ts';
import { Join, JoinColumn, JoinRow, JoinRows } from './join/join.ts';
import { ColumnSelection } from './join/selection/column-selection.ts';
import { DbEventContext, DbEvents } from './events/db-events.ts';
import { Notify, NotifyCallback } from './notify.ts';

export type Cell = {
  route: Route;
  value: JsonValue | JsonValue[] | null;
  row: JsonValue | JsonValue[] | null;
  path: Array<Array<string | number>>;
};

export type Container = {
  rljson: Rljson;
  tree: Json;
  cell: Cell[];
};

export type GetOptions = {
  skipRljson?: boolean;
  skipTree?: boolean;
  skipCell?: boolean;
};

export type ContainerWithControllers = Container & {
  controllers: Record<string, Controller<any, any, any>>;
};

/** Options of {@link Db.insert} */
export interface DbInsertOptions {
  /** Do not notify the observers of the insert */
  readonly skipNotification?: boolean;

  /** Do not write the insert into the insert history */
  readonly skipHistory?: boolean;

  /**
   * Who or what caused the insert. Written into the columns `user` and
   * `context` of the insert history row. Default: the context of the Db.
   */
  readonly context?: HistoryContext;
}

/** Options of {@link Db} */
export interface DbOptions {
  /** The event model of the Db. Default: a new one. */
  readonly events?: DbEvents;

  /**
   * Who or what reads and writes through the Db, passed to every hook.
   * Written into the columns `user` and `context` of every insert and edit
   * history row the Db writes, see {@link Db.historyContext}.
   */
  readonly context?: DbEventContext;
}

/**
 * Access Rljson data
 */
export class Db {
  /**
   * Constructor
   * @param io - The Io instance used to read and write data
   * @param options - The event model and the context of the Db
   */
  constructor(io: Io, options: DbOptions = {}) {
    this.events = options.events ?? new DbEvents();
    this.context = options.context ?? {};
    this._rawIo = io;
    this._io = this.events.io(io, this.context);
    this.core = new Core(this._io, {
      // Cached rows would skip the read hooks
      bypassRowCache: () => this.events.hasReadHooks,
    });
    this.notify = new Notify(this.events);

  }

  /**
   * Returns a ready Db on an empty in-memory Io, e.g. for tests and examples
   */
  static example = async (): Promise<Db> => {
    const io = await IoMem.example();
    await io.isReady();
    return new Db(io);
  };

  /**
   * Core functionalities like importing data, setting and getting tables
   */
  readonly core: Core;

  /**
   * Notification system to register callbacks on data changes
   */
  readonly notify: Notify;

  /**
   * The event model: hooks before reads and writes, observers after writes
   * and inserts. Every read and write of the Db passes it.
   */
  readonly events: DbEvents;

  /**
   * Who or what reads and writes through the Db, passed to every hook and
   * written into every history row, see {@link Db.historyContext}
   */
  readonly context: DbEventContext;

  // ...........................................................................
  /**
   * Returns the history context written into an insert or edit history row
   * @param context - The context of one insert or edit. Default: the context
   * of the Db.
   * @returns The context without undefined values, or undefined if it is
   * empty
   * @throws if the context is invalid, e.g. its user is no short user ID
   */
  historyContext(context?: HistoryContext): HistoryContext | undefined {
    const source = (context ?? this.context) as HistoryContext;
    if (isEmptyHistoryContext(source)) return undefined;
    const errors = validateHistoryContext(source);
    if (errors.length > 0) {
      throw new Error(`Db: invalid history context. ${errors.join(' ')}`);
    }
    const result: HistoryContext = {};
    for (const [key, value] of Object.entries(source)) {
      if (value !== undefined) result[key] = value;
    }
    return result;
  }

  // ...........................................................................
  /**
   * Returns an Io on the store of the Db whose reads and writes pass the
   * hooks of the Db with another context, e.g. to serve a remote peer
   * @param context - Who or what reads and writes through the returned Io
   */
  ioFor(context: DbEventContext): Io {
    return this.events.io(this._rawIo, context);
  }

  /** The Io given to the constructor, without hooks */
  private readonly _rawIo: Io;

  /** The Io the Db reads and writes through, with hooks */
  private readonly _io: Io;

  private _conflictCallbacks: Map<string, ConflictCallback[]> = new Map();

  private _cache: Map<string, Container> = new Map();

  // ...........................................................................
  /**
   * Get data from a route with optional filtering
   * @param route - The route to get data from
   * @param where - Optional filter to apply to the data
   * @param filter - Optional filter to apply to child entries in related tables
   * @param sliceIds - Optional slice IDs to filter the data
   * @returns An array of Rljson objects matching the route and filter
   * @throws {Error} If the route is not valid or if any controller cannot be created
   */
  async get(
    route: Route,
    where: string | Json,
    filter?: ControllerChildProperty[],
    sliceIds?: SliceId[],
    options?: GetOptions,
  ): Promise<ContainerWithControllers> {
    // Validate Route
    if (!route.isValid) throw new Error(`Route ${route.flat} is not valid.`);

    //Isolate Property Key
    const isolatedRoute = await this.isolatePropertyKeyFromRoute(route);

    // Get Controllers
    const controllers = await this.indexedControllers(isolatedRoute);

    // Fetch Data
    const data = await this._get(
      isolatedRoute,
      where,
      controllers,
      filter,
      sliceIds,
      undefined,
      options,
    );

    const dataWithControllers: ContainerWithControllers = {
      ...data,
      ...{ controllers },
    };
    return dataWithControllers;
  }

  // ...........................................................................
  /**
   * Resolves the route and returns corresponding data for any segment of the route,
   * matching recursive filters and where clauses
   *
   * @param route - The route to get data from
   * @param where - The recursive filtering key/value pairs to apply to the data
   * @param controllers - The controllers to use for fetching data
   * @param filter - Optional filter to apply to the data at the current route segment
   * @param sliceIds - Optional slice IDs to filter the data at the current route segment
   * @param routeAccumulator - The accumulated route up to the current segment
   * @param options - Additional options for fetching data
   * @returns - An Rljson object matching the route and filters
   */
  async _get(
    route: Route,
    where: string | Json,
    controllers: Record<string, Controller<any, any, any>>,
    filter?: ControllerChildProperty[],
    sliceIds?: SliceId[],
    routeAccumulator?: Route,
    options?: GetOptions,
  ): Promise<Container> {
    // Safety check: prevent infinite recursion
    const depth = routeAccumulator
      ? routeAccumulator.flat.split('/').length
      : 1;

    /* v8 ignore if -- @preserve */
    if (depth > 100) {
      throw new Error(
        `Db._get: Maximum recursion depth (100) exceeded. ` +
          `This likely indicates a bug in route resolution or where clause construction. ` +
          `Current route: ${route.flat}, routeAccumulator: ${routeAccumulator?.flat}`,
      );
    }

    // Default options
    const opts = options ?? {};

    //Check if cacheable. A cached result would skip the read hooks, which
    //decide anew on every read.
    const routeHasRefs = route.flat != route.flatWithoutRefs;
    const hasFilter = filter !== undefined && filter.length > 0;
    const cacheable =
      !this.events.hasReadHooks && (!!routeHasRefs || !!hasFilter);
    let cacheHash = '';

    if (cacheable) {
      //Activate Cache. A plain string key is an order of magnitude cheaper
      //than hashing a deep clone of the parameters.
      cacheHash =
        route.flat +
        '|' +
        (typeof where === 'string' ? where : JSON.stringify(where)) +
        '|' +
        (filter ? JSON.stringify(filter) : '') +
        '|' +
        (sliceIds ? sliceIds.join(',') : '') +
        '|' +
        (routeAccumulator ? routeAccumulator.flat : '') +
        '|' +
        (opts.skipRljson ? '1' : '0') +
        (opts.skipTree ? '1' : '0') +
        (opts.skipCell ? '1' : '0');

      const cached = this._cache.get(cacheHash);
      if (cached) {
        // Refresh LRU recency
        this._cache.delete(cacheHash);
        this._cache.set(cacheHash, cached);
        return cached;
      }
    }

    const nodeTableKey = route.top.tableKey;
    const nodeRoute = route;
    const nodeRouteRef = await this._getReferenceOfRouteSegment(nodeRoute.top);
    const nodeController = controllers[nodeTableKey];

    const nodeSliceIds = nodeRoute.top.sliceIds ?? sliceIds;

    let nodeWhere = typeof where === 'object' ? { ...where } : where;

    // If not root, remove child prompts from where
    if (!route.isRoot && typeof nodeWhere === 'object') {
      delete nodeWhere[nodeRoute.deeper().top.tableKey];
    }

    // Add ref to where
    /* v8 ignore next -- @preserve */
    nodeWhere = nodeWhere
      ? typeof nodeWhere === 'string'
        ? { _hash: nodeWhere }
        : nodeWhere
      : {};

    //  Add route ref to where
    if (nodeRouteRef && nodeRouteRef.length > 0)
      nodeWhere = { _hash: nodeRouteRef };

    // Delete internal flags
    delete (nodeWhere as Json)['_through'];
    delete (nodeWhere as Json)['_tableKey'];

    // Fetch Node Data (actual access to underlying data model)
    const {
      [nodeTableKey]: { _data: nodeRows, _type: nodeType, _hash: nodeHash },
    } = await nodeController.get(nodeWhere, undefined, route.propertyKey);
    const nodeColumnCfgs = nodeController.tableCfg().columns;

    const filterActive = filter && filter.length > 0;
    const sliceIdActive = nodeSliceIds && nodeSliceIds.length > 0;

    // Pre-build filter map for O(1) lookups instead of O(n) searches
    const filterMap = filterActive
      ? new Map<string, ControllerChildProperty[]>()
      : null;

    if (filterActive) {
      for (const f of filter) {
        if (f.tableKey === nodeTableKey) {
          if (!filterMap!.has(f.ref)) {
            filterMap!.set(f.ref, []);
          }
          filterMap!.get(f.ref)!.push(f);
        }
      }
    }

    // Batch resolve all sliceIds at once instead of awaiting sequentially
    const sliceIdResolvePromises = new Map<string, Promise<SliceId[]>>();
    const nodeSliceIdSet = sliceIdActive ? new Set(nodeSliceIds) : null;

    if (sliceIdActive) {
      for (const nodeRow of nodeRows) {
        if (nodeType === 'cakes') {
          const cake = nodeRow as Cake;
          const key = `${cake.sliceIdsTable}:${cake.sliceIdsRow}`;
          /* v8 ignore next -- @preserve */
          if (!sliceIdResolvePromises.has(key)) {
            sliceIdResolvePromises.set(
              key,
              this._resolveSliceIds(cake.sliceIdsTable, cake.sliceIdsRow),
            );
          }
        } else if (nodeType === 'layers') {
          const layer = nodeRow as Layer;
          const key = `${layer.sliceIdsTable}:${layer.sliceIdsTableRow}`;
          /* v8 ignore next -- @preserve */
          if (!sliceIdResolvePromises.has(key)) {
            sliceIdResolvePromises.set(
              key,
              this._resolveSliceIds(
                layer.sliceIdsTable,
                layer.sliceIdsTableRow,
              ),
            );
          }
        }
      }
    }

    // Wait for all sliceId resolutions in parallel
    const resolvedSliceIds = new Map<string, Set<SliceId>>();
    if (sliceIdResolvePromises.size > 0) {
      const entries = Array.from(sliceIdResolvePromises.entries());
      const results = await Promise.all(entries.map(([, p]) => p));
      entries.forEach(([key], idx) => {
        resolvedSliceIds.set(key, new Set(results[idx]));
      });
    }

    const nodeRowsFiltered: Json[] = [];
    for (const nodeRow of nodeRows) {
      if (!filterActive && !sliceIdActive) {
        nodeRowsFiltered.push(nodeRow);
        continue;
      }

      // Apply Filters
      let filterResult = false;
      const filterProperties: ControllerChildProperty[] = [];
      if (filterActive) {
        const rowFilters = filterMap!.get(nodeRow._hash);
        if (rowFilters) {
          filterProperties.push(...rowFilters);
          filterResult = true;
        }
      } else {
        filterResult = true;
      }

      // Apply SliceIds
      let sliceIdResult = false;
      if (sliceIdActive) {
        switch (nodeType) {
          case 'cakes':
            const cake = nodeRow as Cake;
            const cakeKey = `${cake.sliceIdsTable}:${cake.sliceIdsRow}`;
            const cakeSliceIdSet = resolvedSliceIds.get(cakeKey)!;
            // Use Set intersection for O(n) instead of filter+includes O(n*m)
            for (const sId of nodeSliceIdSet!) {
              if (cakeSliceIdSet.has(sId)) {
                sliceIdResult = true;
                break;
              }
            }
            break;

          case 'layers':
            const layer = nodeRow as Layer;
            const layerKey = `${layer.sliceIdsTable}:${layer.sliceIdsTableRow}`;
            const layerSliceIdSet = resolvedSliceIds.get(layerKey)!;
            for (const sId of nodeSliceIdSet!) {
              if (layerSliceIdSet.has(sId)) {
                sliceIdResult = true;
                break;
              }
            }
            break;
          case 'components':
            if (filterProperties.length > 0) {
              // Use Set for faster lookups
              const componentSliceIdSet = new Set(
                filterProperties.flatMap((f) => f.sliceIds),
              );
              for (const sId of nodeSliceIdSet!) {
                if (componentSliceIdSet.has(sId)) {
                  sliceIdResult = true;
                  break;
                }
              }
            }
            break;
          /* v8 ignore next -- @preserve */
          default:
            sliceIdResult = true;
            break;
        }
      } else {
        sliceIdResult = true;
      }

      if (filterResult && sliceIdResult) nodeRowsFiltered.push(nodeRow);
    }

    // Construct Node w/ only filtered rows
    const node = {
      [nodeTableKey]: {
        _data: nodeRowsFiltered,
        _type: nodeType,
        _hash: nodeHash,
      },
    } as Rljson;

    // Return if is root node (deepest level, base case)
    if (route.isRoot) {
      // Pre-compute common route string to avoid repeated concatenation
      const baseRouteStr =
        (routeAccumulator ? routeAccumulator.flat : nodeTableKey) +
        (nodeHash ? `@${nodeHash}` : '');

      if (route.hasPropertyKey) {
        /* v8 ignore next -- @preserve */
        const isolatedNode = opts.skipRljson
          ? ({} as Rljson)
          : this.isolatePropertyFromComponents(node, route.propertyKey!);

        /* v8 ignore next -- @preserve */
        const routeWithProperty = opts.skipCell
          ? null
          : Route.fromFlat(
              baseRouteStr + `/${route.propertyKey}`,
            ).toRouteWithProperty();

        let result: Container;

        if (nodeType === 'trees') {
          const rljson = node;
          /* v8 ignore next -- @preserve */
          const tree = opts.skipTree
            ? ({} as Json)
            : {
                [nodeTableKey]: {
                  _data: [
                    await (
                      nodeController as TreeController<string, Tree>
                    ).buildTreeFromTrees(nodeRows as Tree[]),
                  ],
                  _type: 'trees',
                },
              };
          /* v8 ignore next -- @preserve */
          const cell = opts.skipCell
            ? ([] as Cell[])
            : await (
                nodeController as TreeController<string, Tree>
              ).buildCellsFromTree(nodeRows as Tree[]);

          result = {
            rljson,
            tree,
            cell,
          };
        } else {
          /* v8 ignore next -- @preserve */
          const tree = opts.skipTree
            ? ({} as Json)
            : { [nodeTableKey]: node[nodeTableKey] };

          /* v8 ignore next -- @preserve */
          const cell = opts.skipCell
            ? ([] as Cell[])
            : (nodeRowsFiltered.map(
                (v, idx) =>
                  ({
                    value: v[route.propertyKey!] ?? null,
                    row: v,
                    route: routeWithProperty,
                    path: [[nodeTableKey, '_data', idx, route.propertyKey]],
                  }) as Cell,
              ) as Cell[]);

          result = {
            rljson: isolatedNode,
            tree,
            cell,
          };
        }

        //Set Cache
        if (cacheable) {
          this._cacheSet(cacheHash, result, route);
        }

        return result;
      }

      const routeObj = opts.skipCell ? null : Route.fromFlat(baseRouteStr);

      /* v8 ignore next -- @preserve */
      const rljson = opts.skipRljson ? ({} as Rljson) : node;
      /* v8 ignore next -- @preserve */
      const tree = opts.skipTree
        ? ({} as Json)
        : { [nodeTableKey]: node[nodeTableKey] };
      /* v8 ignore next -- @preserve */
      const cell = opts.skipCell
        ? ([] as Cell[])
        : (nodeRowsFiltered.map(
            (v, idx) =>
              ({
                value: v[route.propertyKey!] ?? null,
                row: v,
                route: routeObj,
                path: [[nodeTableKey, '_data', idx]],
              }) as Cell,
          ) as Cell[]);

      const result = {
        rljson,
        tree,
        cell,
      };

      if (cacheable) {
        //Set Cache
        this._cacheSet(cacheHash, result, route);
      }

      return result;
    }

    // Fetch Children Data
    const childrenRoute = route.deeper();
    const childrenTableKey = childrenRoute.top.tableKey;
    /* v8 ignore next -- @preserve */
    const childrenWhere = (
      typeof where === 'object' ? (where[childrenTableKey] ?? {}) : {}
    ) as Json | string;

    const childrenThroughProperty = (childrenWhere as any)?._through;

    const nodeChildrenArray = [];

    const nodeRowsMatchingChildrenRefs = new Map<
      string,
      {
        rljson: Json;
        tree: Json;
        cell: Cell[];
      }
    >();

    // Pre-build column reference map outside the loop
    const columnReferenceMap =
      nodeType === 'components'
        ? nodeColumnCfgs
            .filter((c) => c.ref?.tableKey === childrenTableKey)
            .filter(
              (c) => c.ref && ['components', 'cakes'].includes(c.ref.type),
            )
            .reduce((acc, curr) => {
              acc.set(curr.key, curr.ref!.tableKey);
              return acc;
            }, new Map<string, string>())
        : null;

    // Batch fetch all childRefs in parallel. The rows are already in
    // memory, so they are not re-queried by hash.
    const childRefsPromises = nodeRowsFiltered.map((nodeRow) =>
      nodeController.getChildRefsOfRow(nodeRow),
    );
    const allChildRefs = await Promise.all(childRefsPromises);

    // Precompute the accumulator route once — it is identical for all rows
    const childrenRouteAccumulator = Route.fromFlat(
      (routeAccumulator ? routeAccumulator.flat : nodeTableKey) +
        (nodeHash ? `@${nodeHash}` : '') +
        '/' +
        childrenTableKey,
    );

    // Derive per-row children metadata (synchronous)
    const rowContexts = nodeRowsFiltered.map((nodeRow, i) => {
      const nodeRowHash = (nodeRow as any)._hash;

      // Child References of this Node Row = Filter for Children
      const childrenRefs = allChildRefs[i];

      // If cake is referenced, we have to collect all sliceIds from
      // childrenRefs and switch to them
      const childrenRefTypes = new Map<string, string>();
      const childrenRefSliceIds = new Set<SliceId>();

      for (const cr of childrenRefs) {
        if (!!cr.columnKey) {
          const childrenRefColumnCfg = nodeColumnCfgs.find(
            (c) => c.key === cr.columnKey,
          );

          /* v8 ignore else -- @preserve */
          if (childrenRefColumnCfg) {
            /* v8 ignore next -- @preserve */
            childrenRefTypes.set(
              childrenRefColumnCfg.key,
              childrenRefColumnCfg.ref?.type ?? '',
            );
          }

          if (cr.sliceIds && cr.sliceIds.length > 0) {
            //Cake is referenced, switch sliceIds
            for (const sId of cr.sliceIds) {
              childrenRefSliceIds.add(sId);
            }
          }
        }
      }

      const childrenRefTypesSet = new Set<string>([
        ...childrenRefTypes.values(),
      ]);

      /* v8 ignore next -- @preserve */
      if (childrenRefTypesSet.size > 1) {
        throw new Error(
          `Db._get: Multiple reference types found for children of node table "${nodeTableKey}" and row "${nodeRowHash}". Found types: ${[
            ...childrenRefTypesSet,
          ].join(', ')}.`,
        );
      }

      const childrenRefType =
        childrenRefTypesSet.size > 0 ? [...childrenRefTypesSet][0] : null;

      const cakeIsReferenced =
        childrenRefTypes.size > 0 && childrenRefType === 'cakes';

      const componentIsReferenced =
        childrenRefTypes.size > 0 &&
        nodeType === 'components' &&
        childrenRefType === 'components';

      const childrenSliceIds = cakeIsReferenced
        ? [...childrenRefSliceIds]
        : componentIsReferenced
          ? undefined
          : nodeSliceIds;

      return {
        nodeRow,
        nodeRowHash,
        childrenRefs,
        childrenRefTypes,
        cakeIsReferenced,
        childrenSliceIds,
      };
    });

    // Fetch the children of all rows in parallel
    const rowChildrenResults = await Promise.all(
      rowContexts.map((ctx) =>
        this._get(
          childrenRoute,
          childrenWhere,
          controllers,
          ctx.childrenRefs,
          ctx.childrenSliceIds,
          childrenRouteAccumulator,
          opts,
        ),
      ),
    );

    // Iterate over Node Rows to assemble their children
    for (let i = 0; i < rowContexts.length; i++) {
      const { nodeRow, nodeRowHash, childrenRefs, childrenRefTypes, cakeIsReferenced } =
        rowContexts[i];

      const {
        rljson: rowChildrenRljson,
        tree: rowChildrenTree,
        cell: rowChildrenCell,
      } = rowChildrenResults[i];

      // No Children found for where + route => skip
      if (
        !rowChildrenRljson[childrenTableKey] ||
        rowChildrenRljson[childrenTableKey]._data.length === 0
      )
        continue;

      nodeChildrenArray.push(rowChildrenRljson);

      // Skip expensive tree/cell processing if not needed
      /* v8 ignore next -- @preserve */
      if (opts.skipTree && opts.skipCell) {
        nodeRowsMatchingChildrenRefs.set(nodeRowHash, {
          rljson: nodeRow,
          tree: {},
          cell: [],
        });
        continue;
      }

      // Create nodeRowObj only when needed for tree/cell
      const nodeRowObj = { ...nodeRow } as Json;

      if (cakeIsReferenced) {
        const refKey = [...childrenRefTypes.keys()][0] as string;
        nodeRowObj[refKey] = rowChildrenTree;
      }

      // Add Children as ThroughProperty value to Object representation
      if (childrenThroughProperty) {
        const resolvedChildrenHashesSet = new Set(
          rowChildrenRljson[childrenTableKey]._data.map(
            (rc) => rc._hash as string,
          ),
        );

        for (const nr of nodeRowsFiltered) {
          const throughHashesInRowCouldBeArray = (nr as any)[
            childrenThroughProperty
          ];
          const throughHashesInRow = Array.isArray(
            throughHashesInRowCouldBeArray,
          )
            ? throughHashesInRowCouldBeArray
            : [throughHashesInRowCouldBeArray];

          for (const th of throughHashesInRow) {
            if (resolvedChildrenHashesSet.has(th)) {
              //Add Child as ThroughProperty value
              nodeRowObj[childrenThroughProperty] = {
                ...(rowChildrenTree as any)[childrenTableKey],
                _tableKey: childrenTableKey,
              };
              break; // Exit early once matched
            }
          }
        }
      }

      const resolvedChildren = rowChildrenRljson[childrenTableKey]
        ._data as Json[];

      const childrenRefsOfRow = childrenRefs.filter(
        (cr) => cr.tableKey == childrenTableKey,
      );

      // Build hash set for faster lookups
      const resolvedChildrenHashSet = new Set(
        resolvedChildren.map((ch) => ch._hash),
      );

      const matchingChildrenRefs = childrenRefsOfRow.filter((cr) =>
        resolvedChildrenHashSet.has(cr.ref),
      );

      // Build ref map for O(1) lookups
      const matchingRefsMap = new Map(
        matchingChildrenRefs.map((cr) => [cr.ref, cr]),
      );

      // If Layer, construct layer objects with sliceIds relations
      /* v8 ignore else -- @preserve */
      if (nodeType === 'layers') {
        const compChildrenTrees = (
          (rowChildrenTree as any)[childrenTableKey]! as ComponentsTable<Json>
        )._data;
        const compChildrenPaths = rowChildrenCell.map((c) => c.path);

        const components = compChildrenTrees.map((c, idx) => {
          return {
            tree: c,
            path: compChildrenPaths.filter((p) => p[0][2] == idx),
          };
        });

        const layerTreesAndPaths = components.map(({ tree: comp, path }) => {
          const matchedRef = matchingRefsMap.get(comp._hash as string);
          const sliceIds = matchedRef?.sliceIds;

          /* v8 ignore next -- @preserve */
          if (!sliceIds || sliceIds.length === 0) {
            throw new Error(
              `Db._get: No sliceIds found for component ${
                comp._hash
              } of layer ${(nodeRow as any)._hash}.`,
            );
          }
          /* v8 ignore next -- @preserve */
          if (sliceIds.length > 1) {
            throw new Error(
              `Db._get: Multiple sliceIds found for component ${
                comp._hash
              } of layer ${(nodeRow as any)._hash}.`,
            );
          }

          const sliceId = sliceIds[0];

          const pathsForSliceId = path.map((p) => {
            const newPath = [...p[0]];
            newPath[2] = 0;
            return ['add', sliceId, ...newPath];
          });

          return {
            [sliceId]: {
              tree: {
                [childrenTableKey]: {
                  _data: [comp],
                  _type: 'components',
                },
              },
              path: pathsForSliceId,
            },
          };
        });

        const layer: Record<string, any> = {};
        const paths: any[] = [];

        for (const ltap of layerTreesAndPaths) {
          for (const [sliceId, value] of Object.entries(ltap)) {
            layer[sliceId] = value.tree;
            /* v8 ignore next -- @preserve */
            if (!opts.skipCell) {
              paths.push(value.path);
            }
          }
        }

        const rljson = nodeRow;

        /* v8 ignore next -- @preserve */
        const tree = opts.skipTree
          ? {}
          : {
              ...nodeRowObj,
              add: { ...(nodeRowObj.add as Json), ...layer },
            };

        /* v8 ignore next -- @preserve */
        const cell = opts.skipCell
          ? []
          : rowChildrenCell.map(
              (c, idx) =>
                ({
                  ...c,
                  path: [paths.flat()[idx]],
                }) as Cell,
            );

        nodeRowsMatchingChildrenRefs.set(nodeRowHash, {
          rljson,
          tree,
          cell,
        });
      } else if (nodeType === 'cakes') {
        nodeRowsMatchingChildrenRefs.set(nodeRowHash, {
          rljson: nodeRow,
          tree: opts.skipTree
            ? {}
            : {
                ...nodeRowObj,
                layers: { ...(nodeRowObj.layers as Json), ...rowChildrenTree },
              },
          cell: opts.skipCell
            ? []
            : rowChildrenCell.map((c) => ({
                ...c,
                path: c.path.map((p) => ['layers', ...p]),
              })),
        });
      } else if (nodeType === 'components') {
        /* v8 ignore else -- @preserve */
        if (rowChildrenTree && Object.keys(rowChildrenTree).length > 0) {
          const resolvedProperties: Record<string, Json> = {};
          const allCells: Cell[] = [];

          for (const [colKey, childTableKey] of columnReferenceMap!) {
            if (!opts.skipTree) {
              resolvedProperties[colKey] = {
                ...(rowChildrenTree[childTableKey] as Json),
                _tableKey: childTableKey,
              };
            }

            if (!opts.skipCell) {
              const cell = rowChildrenCell.map((c) => ({
                ...c,
                path: c.path
                  .filter((p) => p[0] === childTableKey)
                  .map((p) => [colKey, ...p.slice(1)]),
              }));
              allCells.push(...cell);
            }
          }

          nodeRowsMatchingChildrenRefs.set(nodeRowHash, {
            rljson: nodeRow,
            tree: opts.skipTree
              ? {}
              : {
                  ...nodeRowObj,
                  ...resolvedProperties,
                },
            cell: allCells,
          });
        } else {
          nodeRowsMatchingChildrenRefs.set(nodeRowHash, {
            rljson: nodeRow,
            tree: { ...nodeRowObj },
            cell: rowChildrenCell,
          });
        }
      } else {
        throw new Error(
          `Db._get: Unsupported node type ${nodeType} for getting children.`,
        );
      }
    }

    // Merge Children Data - skip if not needed. Children tables are
    // accumulated in one pass with hash-dedup (first occurrence wins)
    // instead of deep-merging all child results and re-traversing them.
    const nodeChildren = {} as Rljson;
    /* v8 ignore else -- @preserve */
    if (!opts.skipRljson) {
      const seenRowHashes = new Map<string, Set<string>>();
      for (const childRljson of nodeChildrenArray as Rljson[]) {
        for (const tableKey of Object.keys(childRljson)) {
          const table = childRljson[tableKey];
          const existing = nodeChildren[tableKey];

          let seen = seenRowHashes.get(tableKey);
          /* v8 ignore next -- @preserve */
          const rows: Json[] = existing ? (existing._data as Json[]) : [];
          if (!seen) {
            seen = new Set<string>();
            seenRowHashes.set(tableKey, seen);
          }

          for (const row of table._data as Json[]) {
            const rowHash = (row as any)._hash as string;
            if (!seen.has(rowHash)) {
              seen.add(rowHash);
              rows.push(row);
            }
          }

          // Non-array table properties: later values win (merge
          // semantics)
          /* v8 ignore next -- @preserve */
          nodeChildren[tableKey] = (
            existing
              ? { ...existing, ...table, _data: rows }
              : { ...table, _data: rows }
          ) as any;
        }
      }
    }

    // Return Node with matched Children
    const matchedNodeRows = Array.from(nodeRowsMatchingChildrenRefs.values());

    /* v8 ignore next -- @preserve */
    const rljson = opts.skipRljson
      ? ({} as Rljson)
      : ({
          ...node,
          [nodeTableKey]: {
            _data: matchedNodeRows.map((mr) => mr.rljson),
            _type: nodeType,
            ...(nodeHash ? { _hash: nodeHash } : {}),
          },
          ...nodeChildren,
        } as Rljson);
    /* v8 ignore next -- @preserve */
    const tree = opts.skipTree
      ? ({} as Json)
      : {
          [nodeTableKey]: {
            _data: matchedNodeRows.map((mr) => mr.tree),
            _type: nodeType,
            ...(nodeHash ? { _hash: nodeHash } : {}),
          },
        };
    /* v8 ignore next -- @preserve */
    const cell = opts.skipCell
      ? []
      : (() => {
          // Pre-calculate total size and build array directly
          let totalSize = 0;
          for (const mr of matchedNodeRows) {
            totalSize += mr.cell.length;
          }
          const cells: Cell[] = new Array(totalSize);
          let cellIdx = 0;
          for (let rowIdx = 0; rowIdx < matchedNodeRows.length; rowIdx++) {
            const mr = matchedNodeRows[rowIdx];
            for (const c of mr.cell) {
              cells[cellIdx++] = {
                ...c,
                path: c.path.map((p) => [nodeTableKey, '_data', rowIdx, ...p]),
              };
            }
          }
          return cells;
        })();

    const result = {
      rljson,
      tree,
      cell,
    };

    //Set Cache
    if (cacheable) {
      this._cacheSet(cacheHash, result, route);
    }

    return result;
  }

  // ...........................................................................
  /**
   * Maximum number of entries kept in the query cache (LRU eviction)
   */
  private _maxCacheEntries = 500;

  /**
   * Cache keys indexed by the tables their results were built from.
   * Used to invalidate affected entries when a table receives an insert.
   */
  private readonly _cacheKeysByTable = new Map<string, Set<string>>();

  /**
   * Stores a query result in the cache, evicting the least recently used
   * entry when the cache is full
   * @param key - The cache key
   * @param value - The container to cache
   * @param route - The route the result was built from; its tables index
   *   the entry for invalidation
   */
  private _cacheSet(key: string, value: Container, route: Route): void {
    if (this._cache.size >= this._maxCacheEntries) {
      const oldest = this._cache.keys().next().value as string;
      this._cache.delete(oldest);
    }
    this._cache.set(key, value);

    for (const segment of route.segments) {
      let keys = this._cacheKeysByTable.get(segment.tableKey);
      if (!keys) {
        keys = new Set<string>();
        this._cacheKeysByTable.set(segment.tableKey, keys);
      }
      keys.add(key);
    }
  }

  /**
   * Drops all cached query results that involve the given table
   * @param tableKey - The table that received new data
   */
  private _invalidateCacheForTable(tableKey: string): void {
    const keys = this._cacheKeysByTable.get(tableKey);
    if (keys) {
      for (const key of keys) {
        this._cache.delete(key);
      }
      this._cacheKeysByTable.delete(tableKey);
    }
  }

  // ...........................................................................
  /**
   * Get the reference (hash) of a route segment, considering default refs and insertHistory refs
   * @param segment - The route segment to get the reference for
   * @returns
   */
  private async _getReferenceOfRouteSegment(
    segment: RouteSegment<any>,
  ): Promise<string | null> {
    if (Route.segmentHasRef(segment)) {
      if (Route.segmentHasDefaultRef(segment)) {
        // Use given ref
        return Route.segmentRef(segment)!;
      } else {
        // Get ref from insertHistory
        return (await this.getRefOfTimeId(
          segment.tableKey,
          Route.segmentRef(segment)!,
        ))!;
      }
    }
    return null;
  }

  // ...........................................................................
  /**
   * Joins data from layers in an Rljson into a single dataset
   * @param rljson - The Rljson to join data for
   */
  async join(
    columnSelection: ColumnSelection,
    cakeKey: string,
    cakeRef: Ref,
  ): Promise<Join> {
    const {
      tree: { [cakeKey]: cakesTable },
    } = await this.get(
      Route.fromFlat(`${cakeKey}@${cakeRef}`),
      {},
      undefined,
      undefined,
      { skipCell: true, skipRljson: true },
    );

    const cakes = (cakesTable as CakesTable)._data;

    /* v8 ignore next -- @preserve */
    if (cakes.length === 0) {
      throw new Error(
        `Db.join: Cake with ref "${cakeRef}" not found in cake table "${cakeKey}".`,
      );
    }
    /* v8 ignore next -- @preserve */
    if (cakes.length > 1) {
      throw new Error(
        `Db.join: Multiple cakes with ref "${cakeRef}" found in cake table "${cakeKey}".`,
      );
    }
    const cake = cakes[0] as Cake;

    const sliceIds = await this._resolveSliceIds(
      (cake as Cake).sliceIdsTable,
      (cake as Cake).sliceIdsRow,
    );

    // Group columns by their route without the trailing property key —
    // columns of the same component table share one query per slice
    // instead of one query per column. Only routes whose remaining
    // segments are all tables are groupable; others use the direct
    // per-column path.
    const columnMetas = await Promise.all(
      columnSelection.columns.map(async (columnInfo) => {
        const route = Route.fromFlat(columnInfo.route).toRouteWithProperty();
        const groupRoute = Route.fromFlat(route.flatWithoutPropertyKey);
        const isolated = await this.isolatePropertyKeyFromRoute(groupRoute);
        const groupable = !isolated.hasPropertyKey;
        return {
          route,
          propertyKey: route.propertyKey!,
          groupKey: groupRoute.flat,
          groupRoute,
          groupable,
        };
      }),
    );

    const groups = new Map<string, Route>();
    for (const meta of columnMetas) {
      if (meta.groupable && !groups.has(meta.groupKey)) {
        groups.set(meta.groupKey, meta.groupRoute);
      }
    }

    // Fetch the per-slice containers of every route group
    const groupContainers = new Map<
      string,
      Map<SliceId, ContainerWithControllers>
    >();
    await Promise.all(
      Array.from(groups.entries()).map(async ([groupKey, groupRoute]) => {
        groupContainers.set(
          groupKey,
          await this._joinGroupContainers(
            groupRoute,
            cakeKey,
            cakeRef,
            sliceIds,
          ),
        );
      }),
    );

    // Assemble the join rows in original slice and column order
    const sliceRows = await Promise.all(
      sliceIds.map((sliceId) =>
        Promise.all(
          columnMetas.map(async (meta) => {
            /* v8 ignore next -- @preserve */
            const value = meta.groupable
              ? this._derivePropertyContainer(
                  groupContainers.get(meta.groupKey)!.get(sliceId)!,
                  meta.groupRoute,
                  meta.propertyKey,
                )
              : await this.get(meta.route, cakeRef, undefined, [sliceId]);

            const column: JoinColumn = {
              route: meta.route,
              value,
              inserts: null,
            };
            return column;
          }),
        ),
      ),
    );

    const rows: JoinRows = {};
    for (let i = 0; i < sliceIds.length; i++) {
      rows[sliceIds[i]] = sliceRows[i] as JoinRow;
    }

    // Return Join
    return new Join(rows, columnSelection);
  }

  // ...........................................................................
  /**
   * Fetches the per-slice containers of one join route group.
   *
   * Fast path for the standard cake/layer/component shape: the group is
   * fetched ONCE without slice filtering and sliced locally. Any shape
   * deviation falls back to one slice-filtered query per slice — the
   * previous behavior.
   * @param groupRoute - The group route (no property key)
   * @param cakeKey - The cake table key
   * @param cakeRef - The cake row hash
   * @param sliceIds - All slices of the join
   */
  private async _joinGroupContainers(
    groupRoute: Route,
    cakeKey: string,
    cakeRef: Ref,
    sliceIds: SliceId[],
  ): Promise<Map<SliceId, ContainerWithControllers>> {
    const result = new Map<SliceId, ContainerWithControllers>();

    // Single-fetch fast path for cake/layer/component... groups
    let derived: Map<SliceId, ContainerWithControllers> | null = null;
    if (
      groupRoute.segments.length >= 3 &&
      groupRoute.segments[0].tableKey === cakeKey
    ) {
      const base = await this.get(groupRoute, cakeRef);
      derived = this._sliceGroupContainers(
        base,
        groupRoute,
        cakeKey,
        sliceIds,
      );
    }

    await Promise.all(
      sliceIds.map(async (sliceId) => {
        const container =
          derived?.get(sliceId) ??
          (await this.get(groupRoute, cakeRef, undefined, [sliceId]));
        result.set(sliceId, container);
      }),
    );

    return result;
  }

  // ...........................................................................
  /**
   * Derives per-slice containers from one unfiltered cake/layer/component
   * group container. Returns null when the container shape does not
   * match the expected standard shape — the caller then falls back to
   * slice-filtered queries.
   *
   * Path shape of group cells:
   * [cake, '_data', 0, 'layers', layerTable, '_data', 0, 'add', sliceId, ...]
   * @param base - The unfiltered group container
   * @param groupRoute - The group route (cake/layer/component)
   * @param cakeKey - The cake table key
   * @param sliceIds - All slices of the join
   */
  private _sliceGroupContainers(
    base: ContainerWithControllers,
    groupRoute: Route,
    cakeKey: string,
    sliceIds: SliceId[],
  ): Map<SliceId, ContainerWithControllers> | null {
    const chain = groupRoute.segments.map((segment) => segment.tableKey);
    const layerTable = chain[1];

    // Self-referencing chains cannot be sliced per table
    if (new Set(chain).size !== chain.length) return null;

    // Shape guards — single cake row, single layer row
    const cakeTableRl = base.rljson[cakeKey];
    if (!cakeTableRl || cakeTableRl._data.length !== 1) return null;
    const layerTableRl = base.rljson[layerTable];
    if (!layerTableRl || layerTableRl._data.length !== 1) return null;
    for (let i = 2; i < chain.length; i++) {
      /* v8 ignore next -- @preserve */
      if (!base.rljson[chain[i]]) return null;
    }

    const cakeTreeTable = base.tree[cakeKey] as TableType;
    const cakeTreeObj = cakeTreeTable?._data?.[0] as Json | undefined;
    const layersObj = (cakeTreeObj?.layers as Json | undefined)?.[
      layerTable
    ] as TableType | undefined;
    const layerTreeObj = layersObj?._data?.[0] as Json | undefined;
    const addResolved = layerTreeObj?.add as Json | undefined;
    /* v8 ignore next -- @preserve */
    if (!cakeTreeObj || !layersObj || !layerTreeObj || !addResolved) {
      return null;
    }

    const rawAdd = (layerTableRl._data[0] as Layer).add;

    // Bucket cells by slice; any unexpected path shape aborts the
    // fast path
    const cellsBySlice = new Map<string, Cell[]>();
    for (const cell of base.cell) {
      if (cell.path.length !== 1) return null;
      const p = cell.path[0];
      if (
        p[3] !== 'layers' ||
        p[4] !== layerTable ||
        p[7] !== 'add' ||
        typeof p[8] !== 'string'
      ) {
        return null;
      }
      let bucket = cellsBySlice.get(p[8]);
      if (!bucket) {
        bucket = [];
        cellsBySlice.set(p[8], bucket);
      }
      bucket.push(cell);
    }

    const result = new Map<SliceId, ContainerWithControllers>();
    for (const sliceId of sliceIds) {
      const resolvedTree = (addResolved as any)[sliceId] as Json | undefined;
      if (!resolvedTree) continue; // slice not covered — caller falls back

      const cellsOfSlice = cellsBySlice.get(sliceId);
      if (!cellsOfSlice || cellsOfSlice.length === 0) continue;

      // Collect the row hashes of every table below the layer from the
      // resolved slice subtree, level by level
      const hashesPerTable = new Map<string, Set<string>>();
      let levelObjs = (resolvedTree as any)?.[chain[2]]?._data as
        | Json[]
        | undefined;
      if (!Array.isArray(levelObjs)) return null;
      hashesPerTable.set(
        chain[2],
        new Set(levelObjs.map((o) => (o as any)._hash as string)),
      );

      for (let i = 3; i < chain.length; i++) {
        const nextTable = chain[i];
        const nextObjs: Json[] = [];
        for (const obj of levelObjs) {
          for (const value of Object.values(obj)) {
            if (
              value &&
              typeof value === 'object' &&
              (value as any)._tableKey === nextTable &&
              Array.isArray((value as any)._data)
            ) {
              nextObjs.push(...((value as any)._data as Json[]));
            }
          }
        }
        /* v8 ignore next -- @preserve */
        if (nextObjs.length === 0) return null;
        hashesPerTable.set(
          nextTable,
          new Set(nextObjs.map((o) => (o as any)._hash as string)),
        );
        levelObjs = nextObjs;
      }

      // Rebuild the tree with only this slice resolved — mirrors the
      // slice-filtered layer tree {...rawAdd, [sliceId]: resolved}
      const layerTreeOfSlice = {
        ...layerTreeObj,
        add: { ...(rawAdd as Json), [sliceId]: resolvedTree },
      };
      const tree = {
        [cakeKey]: {
          ...cakeTreeTable,
          _data: [
            {
              ...cakeTreeObj,
              layers: {
                ...(cakeTreeObj.layers as Json),
                [layerTable]: { ...layersObj, _data: [layerTreeOfSlice] },
              },
            },
          ],
        },
      } as Json;

      // Per-slice rljson: tables below the layer keep only the slice's
      // rows. The group table data is a sorted superset, so filtering it
      // preserves the order a slice-filtered query produces.
      const rljson = { ...base.rljson } as Rljson;
      for (const [tableKey, hashes] of hashesPerTable) {
        const groupTable = base.rljson[tableKey];
        const rows = (groupTable._data as Json[]).filter((row) =>
          hashes.has((row as any)._hash as string),
        );
        /* v8 ignore next -- @preserve */
        if (rows.length !== hashes.size) return null;
        rljson[tableKey] = { ...groupTable, _data: rows } as any;
      }

      result.set(sliceId, {
        rljson,
        tree,
        cell: cellsOfSlice,
        controllers: base.controllers,
      });
    }

    return result;
  }

  // ...........................................................................
  /**
   * Derives a property column container from its group container —
   * exactly what a get() with the property route would have returned:
   * the leaf table rows are isolated to the property, cell values point
   * at the property and cell paths/routes gain the property suffix.
   * @param base - The group container of the column's route group
   * @param groupRoute - The group route (no property key)
   * @param propertyKey - The property to isolate
   */
  private _derivePropertyContainer(
    base: ContainerWithControllers,
    groupRoute: Route,
    propertyKey: string,
  ): ContainerWithControllers {
    const leafTableKey =
      groupRoute.segments[groupRoute.segments.length - 1].tableKey;

    // rljson: isolate the property from the leaf table rows; the leaf
    // table hash is dropped like isolatePropertyFromComponents does
    const rljson = {} as Rljson;
    for (const tableKey of Object.keys(base.rljson)) {
      const table = base.rljson[tableKey];
      if (tableKey === leafTableKey) {
        rljson[tableKey] = {
          _type: table._type,
          _data: (table._data as Json[]).map((row) =>
            Object.prototype.hasOwnProperty.call(row, propertyKey)
              ? { [propertyKey]: (row as any)[propertyKey], _hash: (row as any)._hash }
              : row,
          ),
        } as any;
      } else {
        rljson[tableKey] = table;
      }
    }

    // cell: values point at the property, paths and routes gain the
    // property suffix
    const routeCache = new Map<string, Route>();
    const cell = base.cell.map((c) => {
      const flatWithProperty = c.route.flat + '/' + propertyKey;
      let route = routeCache.get(flatWithProperty);
      if (!route) {
        route = Route.fromFlat(flatWithProperty).toRouteWithProperty();
        routeCache.set(flatWithProperty, route);
      }
      return {
        route,
        value: (c.row as any)?.[propertyKey] ?? null,
        row: c.row,
        path: c.path.map((p) => [...p, propertyKey]),
      } as Cell;
    });

    return {
      rljson,
      tree: base.tree,
      cell,
      controllers: base.controllers,
    };
  }

  // ...........................................................................
  /**
   * Resolved sliceIds by (table, row hash). SliceIds rows are content
   * addressed and immutable, so results stay valid for the Db lifetime.
   */
  private readonly _resolvedSliceIdsCache = new Map<string, SliceId[]>();

  private async _resolveSliceIds(
    sliceIdTable: string,
    sliceIdRow: string,
  ): Promise<SliceId[]> {
    const cacheKey = sliceIdTable + '|' + sliceIdRow;
    const cached = this._resolvedSliceIdsCache.get(cacheKey);
    if (cached) {
      return cached;
    }

    const sliceIdController: SliceIdController<any, any> =
      new SliceIdController(this.core, sliceIdTable);
    sliceIdController.init();

    const resolvedSliceIds: Set<SliceId> = new Set();

    const {
      [sliceIdTable]: { _data: sliceIds },
    } = await sliceIdController.get(sliceIdRow);

    for (const sliceId of sliceIds) {
      const baseSliceIds = await sliceIdController.resolveBaseSliceIds(
        sliceId as SliceIds,
      );
      for (const sId of baseSliceIds.add) {
        resolvedSliceIds.add(sId);
      }
    }

    const result = Array.from(resolvedSliceIds);
    this._resolvedSliceIdsCache.set(cacheKey, result);
    return result;
  }

  // ...........................................................................
  /**
   * Runs an Insert by executing the appropriate controller(s) based on the Insert's route
   * @param Insert - The Insert to run
   * @returns The result of the Insert as an InsertHistoryRow
   * @throws {Error} If the Insert is not valid or if any controller cannot be created
   */
  async insert(
    route: Route,
    tree: Json,
    options?: DbInsertOptions,
  ): Promise<InsertHistoryRow<any>[]> {
    const controllers = await this.indexedControllers(
      Route.fromFlat(route.flatWithoutRefs),
    );
    const runFns: Record<string, ControllerRunFn<any, any>> = {};
    for (const [tableKey, controller] of Object.entries(controllers)) {
      runFns[tableKey] = controller.insert.bind(controller);
    }
    const insertHistoryRow = await this._insert(route, tree, runFns, {
      ...options,
      context: this.historyContext(options?.context),
    });

    //Write insertHistory
    if (!options?.skipHistory)
      await this._writeInsertHistory(route.top.tableKey, insertHistoryRow[0]);

    //Invalidate cached query results of the affected tables
    for (const tableKey of Object.keys(controllers)) {
      this._invalidateCacheForTable(tableKey);
    }

    return insertHistoryRow;
  }

  // ...........................................................................
  /**
   * Insert pre-decomposed tree nodes into a tree table.
   *
   * Unlike `insert()`, which expects a plain nested object and decomposes it
   * via `treeFromObject()`, this method accepts an array of already-decomposed
   * `Tree` nodes (e.g. from FsScanner). The **root node must be the last
   * element** in the array.
   *
   * The method goes through the full insert pipeline:
   * 1. Writes all nodes via a single `TreeController.insertMany()` call
   *    (one dedup + one sort for the whole batch, not one per node)
   * 2. Creates an InsertHistoryRow automatically
   * 3. Calls `notify.notify()` so Connector observers fire
   *
   * @param treeKey - The tree table key (must end with "Tree")
   * @param trees - Pre-decomposed Tree nodes, root LAST
   * @param options - Optional: skip notification or history, predecessors,
   *   the context of the insert (default: the context of the Db)
   * @returns The InsertHistoryRow for the root node
   */
  async insertTrees(
    treeKey: string,
    trees: Tree[],
    options?: {
      skipNotification?: boolean;
      skipHistory?: boolean;
      previous?: InsertHistoryTimeId[];
      context?: HistoryContext;
    },
  ): Promise<InsertHistoryRow<any>[]> {
    if (!trees || trees.length === 0) {
      throw new Error(
        'Db.insertTrees: trees array must contain at least one node.',
      );
    }

    // Get the TreeController for this table
    const controller = (await this.getController(treeKey)) as TreeController<
      any,
      any
    >;

    // Write all tree nodes in a single import (one dedup + one sort for
    // the whole batch) instead of one import per node.
    const writeResults = await controller.insertMany(trees, 'db.insertTrees');

    /* v8 ignore next -- @preserve */
    if (!writeResults || writeResults.length === 0) {
      throw new Error(
        `Db.insertTrees: TreeController returned no result for root node of table "${treeKey}".`,
      );
    }

    const rootResult = writeResults[0];

    // Add route info to the result
    const route = Route.fromFlat(`/${treeKey}`);
    const result: InsertHistoryRow<any> = {
      ...rootResult,
      route: route.flat,
    };

    // Explicit predecessor override — used to write a merge revision whose
    // InsertHistory.previous references *both* tips of a forked DAG, collapsing
    // the fork to a single tip so detectDagBranch stops re-firing. The override
    // lives only on the InsertHistory row and never affects the tree's content
    // hash, so the merged tree keeps its natural identity.
    if (options?.previous) {
      result.previous = options.previous;
    }

    // Who or what caused the insert, never part of the tree's hash
    Object.assign(
      result,
      historyContextColumns(this.historyContext(options?.context)),
    );

    // Write InsertHistory
    if (!options?.skipHistory) {
      await this._writeInsertHistory(treeKey, result);
    }

    //Invalidate cached query results of the affected table
    this._invalidateCacheForTable(treeKey);

    // Notify observers (Connector picks this up automatically)
    if (!options?.skipNotification) {
      this.notify.notify(route, result);
    }

    return [result];
  }

  // ...........................................................................
  /**
   * Recursively runs controllers based on the route of the Insert
   * @param insert - The Insert to run
   * @param route - The route of the Insert
   * @param runFns - A record of controller run functions, keyed by table name
   * @param options - Notification and history options
   * @param parentBase - Base row ref handed down by the parent cake
   * @returns The result of the Insert
   * @throws {Error} If the route is not valid or if any controller cannot be created
   */
  private async _insert(
    route: Route,
    tree: Json,
    runFns: Record<string, ControllerRunFn<any, any>>,
    options?: DbInsertOptions,
    parentBase?: Ref,
  ): Promise<InsertHistoryRow<any>[]> {
    const results: InsertHistoryRow<any>[] = [];

    //Run parent controller with child refs as value
    const nodeRoute = route;
    const nodeSegment = nodeRoute.segment(0);
    const nodeTableKey = nodeSegment.tableKey;
    const nodeTree = (tree[nodeTableKey] as TableType)!;
    const nodeType = nodeTree._type as ContentType;

    /* v8 ignore next -- @preserve */
    if (nodeTree._data.length === 0) {
      throw new Error(
        `Db._insert: No data found for table "${nodeTableKey}" in route "${route.flat}".`,
      );
    }

    const previousHash = (nodeSegment as any)[nodeTableKey + 'Ref'] ?? null;
    const previousTimeId: string | null =
      (nodeSegment as any)[nodeTableKey + 'InsertHistoryRef'] ?? null;

    const previous: InsertHistoryTimeId[] = previousHash
      ? await this.getTimeIdsForRef(nodeTableKey, previousHash as string)
      : previousTimeId
        ? [previousTimeId]
        : [];

    //If not root, run nested controllers first
    if (!nodeRoute.isRoot && nodeType != 'trees') {
      //Run nested controller first
      const childRoute = nodeRoute.deeper(1);
      const childTableKey = childRoute.top.tableKey;

      if (nodeType === 'cakes') {
        const cakes = (nodeTree as CakesTable)._data;

        /* v8 ignore next -- @preserve */
        if (cakes.length > 1) {
          // throw new Error(
          //   `Db._insert: Multiple cakes found for cake table "${nodeTableKey}" when inserting into child table "${childTableKey}". Only single cake inserts are supported.`,
          // );
        }

        //Check if there is no cake or no childTree --> Add new one
        const cake = cakes[0] as Cake;

        // The new cake inherits everything of the cake it was derived
        // from: untouched layers, sliceIds and id
        const baseCake = (await this._insertBaseRow(
          nodeTableKey,
          await this._segmentRef(nodeSegment),
          (cake as Json)._hash as Ref,
        )) as Cake | null;

        const childTree = (cake.layers as Json)[childTableKey] as TableType;
        const childResults = await this._insert(
          childRoute,
          { [childTableKey]: childTree },
          runFns,
          { context: options?.context },
          baseCake?.layers[childTableKey],
        );

        /* v8 ignore next -- @preserve */
        if (childResults.length > 1) {
          throw new Error(
            `Db._insert: Multiple inserts returned for child table "${childTableKey}" when inserting into cake table "${nodeTableKey}". Only single child inserts are supported.`,
          );
        }

        const childResult = childResults[0];

        const insertValue = {
          ...(baseCake as Json),
          ...(cake as any as Json),
          ...{
            layers: {
              ...baseCake?.layers,
              ...cake.layers,
              ...{
                [childTableKey]: (childResult as any)[childTableKey + 'Ref'],
              },
            },
          },
        };
        const runFn = runFns[nodeTableKey];
        const result = await runFn('add', rmhsh(insertValue), 'db.insert');
        results.push(
          ...result.map((r) => ({
            ...r,
            ...{ previous },
            ...{ route: route.flat },
          })),
        );
      }
      if (nodeType === 'layers') {
        const layers = (nodeTree as LayersTable)._data;

        //Check what if there is no layer or no compomentTree --> Add new one

        // Edited layers are written as delta on top of the layer they
        // were derived from, so that untouched slices are inherited
        const segmentRef = await this._segmentRef(nodeSegment);

        // Write the components of all layers and slices in parallel
        const layerResults = await Promise.all(
          layers.map(async (layer) => {
            const baseLayer = (await this._insertBaseRow(
              nodeTableKey,
              segmentRef ?? parentBase,
              (layer as Json)._hash as Ref,
            )) as Layer | null;

            const sliceEntries = Object.entries(layer.add).filter(
              ([sliceId]) => sliceId !== '_hash',
            );

            const writtenSlices = await Promise.all(
              sliceEntries.map(async ([sliceId, componentTree]) => {
                const writtenComponents = await this._insert(
                  childRoute,
                  componentTree as any,
                  runFns,
                  { context: options?.context },
                );

                /* v8 ignore next -- @preserve */
                if (writtenComponents.length > 1) {
                  throw new Error(
                    `Db._insert: Multiple components written for layer "${
                      (layer as any)._hash
                    }" and sliceId "${sliceId}" is currently not supported.`,
                  );
                }

                const writtenComponent = writtenComponents[0];

                /* v8 ignore next -- @preserve */
                if (
                  !writtenComponent ||
                  !(writtenComponent as any)[childTableKey + 'Ref']
                ) {
                  throw new Error(
                    `Db._insert: No component reference returned for layer "${
                      (layer as any)._hash
                    }" and sliceId "${sliceId}".`,
                  );
                }

                return [
                  sliceId,
                  (writtenComponent as any)[childTableKey + 'Ref'],
                ] as const;
              }),
            );

            const layerInsert: Record<SliceId, ComponentRef> =
              Object.fromEntries(writtenSlices);

            const runFn = runFns[nodeTableKey];
            return runFn(
              'add',
              rmhsh({
                ...(baseLayer && {
                  sliceIdsTable: baseLayer.sliceIdsTable,
                  sliceIdsTableRow: baseLayer.sliceIdsTableRow,
                  componentsTable: baseLayer.componentsTable,
                }),
                ...layer,
                ...{ add: layerInsert },
                ...(baseLayer && { base: baseLayer._hash }),
              }),
              'db.insert',
            );
          }),
        );

        for (const result of layerResults) {
          results.push(
            ...result.map((r) => ({
              ...r,
              ...{ previous },
              ...{ route: route.flat },
            })),
          );
        }
      }
      if (
        (
          [
            'components',
            'edits',
            'multiEdits',
            'editHistory',
            'head',
          ] as ContentType[]
        ).includes(nodeType)
      ) {
        const runFn = runFns[nodeTableKey];
        const components = (nodeTree as ComponentsTable<Json>)._data;

        // Resolve and write all components in parallel
        const componentResults = await Promise.all(
          components.map(async (component) => {
            const resolvedComponent = { ...component } as Json;
            for (const [property, value] of Object.entries(component)) {
              if (
                (value as any).hasOwnProperty('_tableKey') &&
                (value as any)._tableKey === childTableKey
              ) {
                const writtenReferences = await this._insert(
                  childRoute,
                  { [childTableKey]: value as any },
                  runFns,
                  { context: options?.context },
                );
                resolvedComponent[property] = writtenReferences.map(
                  (wr) => (wr as any)[childTableKey + 'Ref'],
                );
              }
            }

            return runFn('add', rmhsh(resolvedComponent), 'db.insert');
          }),
        );

        for (const result of componentResults) {
          results.push(
            ...result.map((r) => ({
              ...r,
              ...{ previous },
              ...{ route: route.flat },
            })),
          );
        }
      }
    } else {
      //Run root controller
      const runFn = runFns[nodeTableKey];

      if (
        (
          [
            'components',
            'edits',
            'multiEdits',
            'editHistory',
            'head',
          ] as ContentType[]
        ).includes(nodeType)
      ) {
        const components = rmhsh(
          (tree as any)[nodeTableKey],
        ) as ComponentsTable<Json>;

        // Write all components in parallel, results in original order
        const componentResults = await Promise.all(
          components._data.map((component) => {
            /* v8 ignore next -- @preserve */
            if (!component) return null;

            delete (component as any)._tableKey;
            delete (component as any)._type;

            return runFn('add', component, 'db.insert');
          }),
        );

        for (const result of componentResults) {
          /* v8 ignore next -- @preserve */
          if (!result) continue;
          results.push(
            ...result.map((r) => ({
              ...r,
              ...{ previous },
              ...{ route: route.flat },
            })),
          );
        }
      }
      if (nodeType === 'layers') {
        const layers = rmhsh((tree as any)[nodeTableKey]);
        const layerResults = await Promise.all(
          (layers as LayersTable)._data.map((layer) =>
            runFn('add', layer, 'db.insert'),
          ),
        );
        for (const result of layerResults) {
          results.push(
            ...result.map((r) => ({
              ...r,
              ...{ previous },
              ...{ route: route.flat },
            })),
          );
        }
      }
      if (nodeType === 'cakes') {
        const cakes = rmhsh((tree as any)[nodeTableKey]);
        const cakeResults = await Promise.all(
          (cakes as CakesTable)._data.map((cake) =>
            runFn('add', cake, 'db.insert'),
          ),
        );
        for (const result of cakeResults) {
          results.push(
            ...result.map((r) => ({
              ...r,
              ...{ previous },
              ...{ route: route.flat },
            })),
          );
        }
      }
      if (nodeType === 'trees') {
        const treeObject = (tree[nodeTableKey] as any)._data[0];
        /* v8 ignore next -- @preserve */
        if (!treeObject) {
          throw new Error(
            `Db._insert: No tree data found for table "${nodeTableKey}" in route "${route.flat}".`,
          );
        }
        const trees = treeFromObject(treeObject, true);

        // Not batched via TreeController.insertMany() like Db.insertTrees:
        // `runFn` here is a generic ControllerRunFn bound once per table in
        // insert() (used uniformly for cakes/layers/components/trees), not
        // a concrete TreeController instance, so a tree-specific bulk
        // import isn't reachable through this abstraction. This path also
        // isn't the large-catalog bottleneck — bulk file-sync trees go
        // through Db.insertTrees, not this nested-document Db.insert().
        const writePromises = trees.map((tree) =>
          runFn('add', tree, 'db.insert'),
        );
        const writeResults = await Promise.all(writePromises);

        // Only add the root item (last tree) to results if anything was written
        const lastResult = writeResults[writeResults.length - 1];
        /* v8 ignore else -- @preserve */
        if (lastResult && lastResult.length > 0) {
          results.push(
            ...lastResult.map((r) => ({
              ...r,
              ...{ previous },
              ...{ route: route.flat },
            })),
          );
        }
      }
    }

    //Who or what caused the insert, never part of the data's hash
    if (options?.context) {
      const columns = historyContextColumns(options.context);
      for (const result of results) {
        Object.assign(result, columns);
      }
    }

    //Notify listeners. All results of this level share the same route,
    //so it is parsed only once.
    if (!options?.skipNotification && results.length > 0) {
      const notifyRoute = Route.fromFlat(results[0].route);
      for (const result of results) {
        this.notify.notify(notifyRoute, result);
      }
    }

    return results;
  }

  // ...........................................................................
  /**
   * Resolves the ref of a route segment. TimeIds are mapped to their ref.
   * @param segment - The route segment
   * @returns The ref of the segment or undefined if it carries none
   */
  private async _segmentRef(segment: RouteSegment<any>): Promise<Ref | undefined> {
    const ref = Route.segmentRef(segment);
    if (!ref) return undefined;
    if (!isTimeId(ref)) return ref;
    return (await this.getRefOfTimeId(segment.tableKey, ref)) ?? undefined;
  }

  // ...........................................................................
  /**
   * Finds the stored row an inserted cake or layer row is derived from.
   * Candidates are checked in order, the first stored one wins.
   * @param tableKey - The table of the row
   * @param candidates - Refs that may point to the previous row
   * @returns The previous row or null if none of the candidates is stored
   */
  private async _insertBaseRow(
    tableKey: string,
    ...candidates: (Ref | undefined)[]
  ): Promise<Json | null> {
    for (const ref of candidates) {
      if (!ref) continue;
      const { [tableKey]: table } = await this.core.readRow(tableKey, ref);
      const row = table?._data?.[0];
      if (row) return row as Json;
    }
    return null;
  }

  // ...........................................................................
  /**
   * Registers a callback to be called when an Insert is made on the given route
   * @param route - The route to register the callback on
   * @param callback - The callback to be called when an Insert is made
   */
  registerObserver(route: Route, callback: NotifyCallback<any>) {
    this.notify.register(route, callback);
  }

  // ...........................................................................
  /**
   * Unregisters a callback from the given route
   * @param route - The route to unregister the callback from
   * @param callback - The callback to be unregistered
   */
  unregisterObserver(route: Route, callback: NotifyCallback<any>) {
    this.notify.unregister(route, callback);
  }

  // ...........................................................................
  /**
   * Unregisters all observers from all routes
   */
  unregisterAllObservers(route: Route) {
    this.notify.unregisterAll(route);
  }

  // ...........................................................................
  /**
   * Registers a callback to be called when a DAG conflict is detected
   * on the given route.
   * @param route - The route to register the conflict callback on
   * @param callback - The callback to invoke with the Conflict
   */
  registerConflictObserver(route: Route, callback: ConflictCallback) {
    const key = route.flat;
    this._conflictCallbacks.set(key, [
      ...(this._conflictCallbacks.get(key) || []),
      callback,
    ]);
  }

  // ...........................................................................
  /**
   * Unregisters a specific conflict callback from the given route.
   * @param route - The route to unregister the callback from
   * @param callback - The callback to remove
   */
  unregisterConflictObserver(route: Route, callback: ConflictCallback) {
    const key = route.flat;
    const callbacks = this._conflictCallbacks.get(key);
    /* v8 ignore else -- @preserve */
    if (callbacks) {
      this._conflictCallbacks.set(
        key,
        callbacks.filter((cb) => cb !== callback),
      );
    }
  }

  // ...........................................................................
  /**
   * Unregisters all conflict callbacks from the given route.
   * @param route - The route to clear conflict callbacks for
   */
  unregisterAllConflictObservers(route: Route) {
    this._conflictCallbacks.delete(route.flat);
  }

  // ...........................................................................
  /**
   * Get a controller for a specific table
   * @param tableKey - The key of the table to get the controller for
   * @param refs - Optional references required by some controllers
   * @returns A controller for the specified table
   * @throws {Error} If the table does not exist or if the table type is not supported
   */
  /**
   * Initialized controllers by table key. Only ref-less controllers are
   * cached — controllers with refs carry per-call state. Invalidated
   * when the table configuration version changes.
   */
  private readonly _controllerCache = new Map<
    string,
    Controller<any, any, any>
  >();
  private _controllerCacheCfgVersion = -1;

  async getController(tableKey: string, refs?: ControllerRefs) {
    const cacheable = refs === undefined;

    if (cacheable) {
      if (this._controllerCacheCfgVersion !== this.core.cfgVersion) {
        this._controllerCache.clear();
        this._controllerCacheCfgVersion = this.core.cfgVersion;
      }
      const cached = this._controllerCache.get(tableKey);
      if (cached) {
        return cached;
      }
    }

    // Validate Table
    const hasTable = await this.core.hasTable(tableKey);
    if (!hasTable) {
      throw new Error(`Db.getController: Table ${tableKey} does not exist.`);
    }

    // Get Content Type of Table
    const contentType = await this.core.contentType(tableKey);

    // Create Controller
    const controller = await createController(
      contentType,
      this.core,
      tableKey,
      refs,
    );

    if (cacheable) {
      this._controllerCache.set(tableKey, controller);
    }

    return controller;
  }

  // ...........................................................................
  public async indexedControllers(
    route: Route,
  ): Promise<Record<string, Controller<any, any, any>>> {
    // Create Controllers
    const controllers: Record<string, Controller<any, any, any>> = {};
    const isolatedRoute = await this.isolatePropertyKeyFromRoute(route);

    for (let i = 0; i < isolatedRoute.segments.length; i++) {
      const segment = isolatedRoute.segments[i];
      const tableKey = segment.tableKey;
      //Base is helpful for cake and layer controllers. It contains the ref of
      // the base cake for taking over default layers definitions
      const segmentRef = Route.segmentRef(segment);
      const base = segmentRef
        ? isTimeId(segmentRef)
          ? await this.getRefOfTimeId(tableKey, segmentRef)
          : segmentRef
        : null;

      controllers[tableKey] ??= await this.getController(
        tableKey,
        base ? ({ base } as ControllerRefs) : undefined,
      );
    }

    return controllers;
  }

  // ...........................................................................
  /**
   * Detects whether the InsertHistory for a table has diverged into
   * multiple branches (multiple "tips" — leaf nodes in the DAG).
   *
   * A tip is a timeId that is NOT referenced as `previous` by any other
   * InsertHistory row. Two or more tips indicate a DAG fork (conflict).
   * @param table - The table name (without "InsertHistory" suffix)
   * @returns A Conflict if a DAG branch is detected, or null otherwise
   */
  async detectDagBranch(table: string): Promise<Conflict | null> {
    const state = await this._dagTipsFor(table);
    if (!state) return null;

    if (state.tips.size > 1) {
      return {
        table,
        type: 'dagBranch',
        detectedAt: Date.now(),
        branches: [...state.tips],
      };
    }

    return null;
  }

  // ...........................................................................
  /**
   * Current InsertHistory DAG state per table. `tips` are timeIds no
   * other row references as `previous`; `referenced` are all timeIds
   * appearing as someone's `previous`. Tracking both makes the
   * incremental update equal to a fresh scan for ANY row arrival order
   * (e.g. a parent row synced after its descendant). Initialized with
   * one full scan, then maintained per insert — no full history dump
   * per written row.
   */
  private readonly _dagTips = new Map<
    string,
    { tips: Set<string>; referenced: Set<string> }
  >();

  /**
   * Returns the DAG tip state of a table's InsertHistory, scanning the
   * history once on first access.
   * @param table - The table name (without "InsertHistory" suffix)
   * @returns The tip state or null if the history table does not exist
   */
  private async _dagTipsFor(
    table: string,
  ): Promise<{ tips: Set<string>; referenced: Set<string> } | null> {
    const existing = this._dagTips.get(table);
    if (existing) return existing;

    const insertHistoryTable = table + 'InsertHistory';
    const hasTable = await this.core.hasTable(insertHistoryTable);
    if (!hasTable) return null;

    const dump = await this.core.dumpTable(insertHistoryTable);
    const rows = dump[insertHistoryTable]._data as InsertHistoryRow<any>[];

    // Build set of all timeIds that appear as someone's previous
    const referenced = new Set<string>();
    for (const row of rows) {
      if (row.previous) {
        for (const p of row.previous) {
          referenced.add(p);
        }
      }
    }

    // Tips are rows whose timeId is NOT referenced
    const tips = new Set<string>();
    for (const row of rows) {
      if (!referenced.has(row.timeId)) {
        tips.add(row.timeId);
      }
    }

    const state = { tips, referenced };
    this._dagTips.set(table, state);
    return state;
  }

  /**
   * Applies a freshly written InsertHistory row to the tracked DAG tip
   * state. Only updates already initialized states — a cold start scans
   * the full history including the new row anyway.
   * @param table - The table the row was written for
   * @param row - The written InsertHistory row
   */
  private _applyRowToDagTips(table: string, row: InsertHistoryRow<any>): void {
    const state = this._dagTips.get(table);
    if (!state) return;

    if (row.previous) {
      for (const p of row.previous) {
        state.referenced.add(p);
        state.tips.delete(p);
      }
    }

    // A row already referenced by an earlier-arrived descendant is not
    // a tip (out-of-order arrival)
    if (!state.referenced.has(row.timeId)) {
      state.tips.add(row.timeId);
    }
  }

  // ...........................................................................
  /**
   * Fires conflict callbacks registered on the route derived from the table.
   * @param table - The table name
   * @param conflict - The detected conflict
   */
  private _notifyConflict(table: string, conflict: Conflict) {
    const route = Route.fromFlat(`/${table}`);
    const callbacks = this._conflictCallbacks.get(route.flat);
    if (callbacks) {
      for (const cb of callbacks) {
        cb(conflict);
      }
    }
  }

  // ...........................................................................
  /**
   * Adds an InsertHistory row to the InsertHistory table of a table
   * @param table - The table the Insert was made on
   * @param InsertHistoryRow - The InsertHistory row to add
   * @throws {Error} If the InsertHistory table does not exist
   */
  private async _writeInsertHistory(
    table: string,
    insertHistoryRow: InsertHistoryRow<any>,
  ): Promise<void> {
    const insertHistoryTable = table + 'InsertHistory';

    //Write InsertHistory row to io. The row is constructed internally,
    //so validation can be skipped.
    await this.core.import(
      {
        [insertHistoryTable]: {
          _data: [insertHistoryRow],
          _type: 'insertHistory',
        },
      },
      { validate: false },
    );

    // Maintain the DAG tips incrementally instead of re-scanning the
    // whole history per insert
    this._applyRowToDagTips(table, insertHistoryRow);

    // Detect DAG branches after writing
    const conflict = await this.detectDagBranch(table);
    if (conflict) {
      this._notifyConflict(table, conflict);
    }
  }

  // ...........................................................................
  /**
   * Add a multiEdit
   * @param cakeKey - The cake table key
   * @param multiEdit - The multiEdit to add
   */
  public async addMultiEdit(cakeKey: string, multiEdit: MultiEdit) {
    return this.insert(
      Route.fromFlat(cakeKey + 'MultiEdits'),
      {
        [cakeKey + 'MultiEdits']: {
          _data: [multiEdit],
          _type: 'multiEdits' as ContentType,
        } as MultiEditsTable,
      },
      { skipHistory: true },
    );
  }

  // ...........................................................................
  /**
   * Get multiEdits
   * @param cakeKey - The cake table key
   * @param where - The where clause to filter multiEdits
   */
  public async getMultiEdits(
    cakeKey: string,
    where: string | Json,
  ): Promise<MultiEdit[]> {
    const multiEditController = await this.getController(
      cakeKey + 'MultiEdits',
    );
    const { [cakeKey + 'MultiEdits']: result } =
      await multiEditController.get(where);
    return result._data as MultiEdit[];
  }

  // ...........................................................................
  /**
   * Add an edit
   * @param cakeKey - The cake table key
   * @param edit - The edit to add
   */
  public async addEdit(cakeKey: string, edit: Edit) {
    return this.insert(
      Route.fromFlat(cakeKey + 'Edits'),
      {
        [cakeKey + 'Edits']: {
          _data: [edit],
          _type: 'edits' as ContentType,
        } as EditsTable,
      },
      { skipHistory: true },
    );
  }

  // ...........................................................................
  /**
   * Get edits
   * @param cakeKey - The cake table key
   * @param where - The where clause to filter edits
   */
  public async getEdits(
    cakeKey: string,
    where: string | Json,
  ): Promise<Edit[]> {
    const editController = await this.getController(cakeKey + 'Edits');
    const { [cakeKey + 'Edits']: result } = await editController.get(where);
    return result._data as Edit[];
  }

  // ...........................................................................
  /**
   * Add an edit history entry
   * @param cakeKey - The cake table key
   * @param editHistory - The edit history entry to add. Without a `user` and
   *   `context` of its own it gets the context of the Db, see
   *   {@link Db.historyContext}.
   */
  public async addEditHistory(cakeKey: string, editHistory: EditHistory) {
    const context = this.historyContext(historyContextOf(editHistory));
    editHistory = { ...editHistory, ...historyContextColumns(context) };
    return this.insert(
      Route.fromFlat(cakeKey + 'EditHistory'),
      {
        [cakeKey + 'EditHistory']: {
          _data: [editHistory],
          _type: 'editHistory' as ContentType,
        } as EditHistoryTable,
      },
      { skipHistory: true },
    );
  }

  // ...........................................................................
  /**
   * Get edit history entries
   * @param cakeKey - The cake table key
   * @param where - The where clause to filter edit history entries
   */
  public async getEditHistories(
    cakeKey: string,
    where: string | Json,
  ): Promise<EditHistory[]> {
    const editHistoryController = await this.getController(
      cakeKey + 'EditHistory',
    );

    const { [cakeKey + 'EditHistory']: result } =
      await editHistoryController.get(where);

    // Precompute timestamps once instead of re-parsing them inside the
    // sort comparator
    const rows = result._data as EditHistory[];
    const timestamps = new Map<string, number>();
    for (const row of rows) {
      timestamps.set(row.timeId, getTimeIdTimestamp(row.timeId)!);
    }

    /* v8 ignore next -- @preserve */
    return rows.sort(
      (h1, h2) => timestamps.get(h2.timeId)! - timestamps.get(h1.timeId)!,
    );
  }

  // ...........................................................................
  /**
   * Get the InsertHistory of a table
   * @param table - The table to get the InsertHistory for
   * @throws {Error} If the InsertHistory table does not exist
   */
  async getInsertHistory(
    table: string,
    options?: { sorted?: boolean; ascending?: boolean },
  ): Promise<Rljson> {
    const insertHistoryTable = table + 'InsertHistory';
    const hasTable = await this.core.hasTable(insertHistoryTable);
    if (!hasTable) {
      throw new Error(`Db.getInsertHistory: Table ${table} does not exist`);
    }

    if (options === undefined) {
      options = { sorted: false, ascending: true };
    }

    if (options.sorted) {
      const dumpedTable = await this.core.dumpTable(insertHistoryTable);
      const tableData = dumpedTable[insertHistoryTable]
        ._data as InsertHistoryRow<any>[];

      //Sort table
      tableData.sort((a, b) =>
        options!.ascending
          ? a.timeId.localeCompare(b.timeId)
          : b.timeId.localeCompare(a.timeId),
      );

      return {
        [insertHistoryTable]: { _data: tableData, _type: 'insertHistory' },
      };
    }

    return this.core.dumpTable(insertHistoryTable);
  }

  // ...........................................................................
  /**
   * Get a specific InsertHistory row from a table
   * @param table - The table to get the InsertHistory row from
   * @param ref - The reference of the InsertHistory row to get
   * @returns The InsertHistory row or null if it does not exist
   * @throws {Error} If the Inserts table does not exist
   */
  async getInsertHistoryRowsByRef(
    table: string,
    ref: string,
  ): Promise<InsertHistoryRow<any>[]> {
    const insertHistoryTable = table + 'InsertHistory';
    const {
      [insertHistoryTable]: { _data: insertHistory },
    } = await this.core.readRows(insertHistoryTable, { [table + 'Ref']: ref });
    return insertHistory as InsertHistoryRow<any>[];
  }

  // ...........................................................................
  /**
   * Get a specific InsertHistory row from a table by its timeId
   * @param table - The table to get the InsertHistory row from
   * @param timeId - The timeId of the InsertHistory row to get
   * @returns The InsertHistory row or null if it does not exist
   * @throws {Error} If the Inserts table does not exist
   */
  async getInsertHistoryRowByTimeId(
    table: string,
    timeId: InsertHistoryTimeId,
  ): Promise<InsertHistoryRow<any>> {
    const insertHistoryTable = table + 'InsertHistory';
    const { [insertHistoryTable]: result } = await this.core.readRows(
      insertHistoryTable,
      {
        timeId,
      },
    );
    return result._data?.[0];
  }

  // ...........................................................................
  /**
   * Get all timeIds for a specific ref in a table
   * @param table - The table to get the timeIds from
   * @param ref - The reference to get the timeIds for
   * @returns An array of timeIds
   * @throws {Error} If the Inserts table does not exist
   */
  async getTimeIdsForRef(
    table: string,
    ref: Ref,
  ): Promise<InsertHistoryTimeId[]> {
    const insertHistoryTable = table + 'InsertHistory';
    const { [insertHistoryTable]: result } = await this.core.readRows(
      insertHistoryTable,
      {
        [table + 'Ref']: ref,
      },
    );
    return result._data?.map((r) => r.timeId);
  }

  // ...........................................................................
  /**
   * Get the ref for a specific timeId in a table
   * @param table - The table to get the ref from
   * @param timeId - The timeId to get the ref for
   * @returns The ref or null if it does not exist
   * @throws {Error} If the Inserts table does not exist
   */
  async getRefOfTimeId(
    table: string,
    timeId: InsertHistoryTimeId,
  ): Promise<Ref | null> {
    const insertHistoryTable = table + 'InsertHistory';
    const { [insertHistoryTable]: result } = await this.core.readRows(
      insertHistoryTable,
      {
        timeId,
      },
    );
    return (result._data?.[0] as any)?.[table + 'Ref'];
  }

  // ...........................................................................
  /**
   * Isolates the property key from the last segment of a route if it is a property of a component
   * @param route - The route to extract property key from
   * @returns A route with extracted property key
   */
  async isolatePropertyKeyFromRoute(route: Route): Promise<Route> {
    const segments = route.segments;
    // Probe all segments in parallel (results are independent)
    const tablesExist = await Promise.all(
      segments.map((segment) => this.core.hasTable(segment.tableKey)),
    );

    let propertyKey = '';
    let result: Route = route;
    for (let i = segments.length; i > 0; i--) {
      const segment = segments[i - 1];

      /* v8 ignore next -- @preserve */
      if (!tablesExist[i - 1]) {
        propertyKey =
          propertyKey.length > 0
            ? segment.tableKey + '/' + propertyKey
            : segment.tableKey;
        result = result.upper();
        result.propertyKey = propertyKey;
      }
    }
    return result;
  }

  // ...........................................................................
  /**
   * Isolates a property from all components in an Rljson
   * @param rljson - The Rljson to isolate the property from
   * @param propertyKey - The property key to isolate
   * @returns A new Rljson with only the isolated property
   */
  isolatePropertyFromComponents(rljson: Rljson, propertyKey: string): Rljson {
    const result: Rljson = {};
    for (const tableKey of Object.keys(rljson)) {
      const table = rljson[tableKey];
      const newData = table._data.map((row: any) => {
        if (row.hasOwnProperty(propertyKey)) {
          return {
            [propertyKey]: row[propertyKey],
            _hash: row._hash,
          };
        } else {
          return row;
        }
      });
      result[tableKey] = {
        _type: table._type,
        _data: newData,
      };
    }
    return result;
  }

  // ...........................................................................
  /**
   * Clone the Db instance with a new Io instance
   * @param io - The new Io instance
   * @returns A new Db instance with the same cache as the current instance
   */
  clone(io: Io): Db {
    const newDb = new Db(io);
    newDb.setCache(new Map(this._cache));
    return newDb;
  }

  // ...........................................................................
  /**
   * Get the current cache of the Db instance
   */
  get cache() {
    return this._cache;
  }

  // ...........................................................................
  /**
   * Set the cache of the Db instance
   * @param cache - The new cache to set
   */
  setCache(cache: Map<string, Container>) {
    this._cache = cache;
  }
}
