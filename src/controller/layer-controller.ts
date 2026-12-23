// @license
// Copyright (c) 2025 Rljson
//
// Use of this source code is governed by terms that can be
// found in the LICENSE file in the root of this package.

import { hsh } from '@rljson/hash';
import { Json, JsonValue } from '@rljson/json';
import {
  ComponentRef,
  InsertCommand,
  InsertHistoryRow,
  isSliceIdKey,
  Layer,
  LayerRef,
  LayersTable,
  mergeLayer,
  Ref,
  Rljson,
  SliceId,
  SliceIds,
  SliceIdsRef,
  TableKey,
  timeId,
} from '@rljson/rljson';

import { Core } from '../core.ts';

import { BaseController } from './base-controller.ts';
import {
  Controller,
  ControllerChildProperty,
  ControllerRefs,
} from './controller.ts';
import { SliceIdController } from './slice-id-controller.ts';

export interface LayerControllerRefs extends Partial<Layer> {
  base?: LayerRef;
  sliceIdsTable: TableKey;
  sliceIdsTableRow: SliceIdsRef;
  componentsTable: TableKey;
}

export class LayerController<N extends string, C extends Layer>
  extends BaseController<LayersTable, C>
  implements Controller<LayersTable, C, N>
{
  constructor(
    protected readonly _core: Core,
    protected readonly _tableKey: TableKey,
    private _refs?: LayerControllerRefs,
  ) {
    super(_core, _tableKey);
    this._contentType = 'layers';
  }

  async init() {
    // Validate Table

    // Table must be of type layers
    const contentType = await this._core.contentType(this._tableKey);
    if (contentType !== 'layers') {
      throw new Error(`Table ${this._tableKey} is not of type layers.`);
    }

    //Get TableCfg
    this._tableCfg = await this._core.tableCfg(this._tableKey);

    // Validate refs or try to read them from the first row of the table
    if (this._refs && this._refs.base) {
      // Validate base layer exists
      const {
        [this._tableKey]: { _data: baseLayers },
      } = await this._core.readRow(this._tableKey, this._refs.base);

      // Base layer must exist
      if (baseLayers.length === 0) {
        throw new Error(`Base layer ${this._refs.base} does not exist.`);
      }

      const baseLayer = baseLayers[0] as Layer;

      // Try to read sliceIds from base layer if not provided directly
      /* v8 ignore next if -- @preserve */
      if (
        !this._refs.sliceIdsTable ||
        !this._refs.sliceIdsRow ||
        !this._refs.componentsTable
      ) {
        this._refs = {
          sliceIdsTable: baseLayer.sliceIdsTable,
          sliceIdsTableRow: baseLayer.sliceIdsTableRow,
          componentsTable: baseLayer.componentsTable,
        };
      }
    }
  }

  async insert(
    command: InsertCommand,
    value: C,
    origin?: Ref,
    refs?: ControllerRefs,
  ): Promise<InsertHistoryRow<any>[]> {
    // Validate command
    if (!command.startsWith('add') && !command.startsWith('remove')) {
      throw new Error(
        `Command ${command} is not supported by LayerController.`,
      );
    }
    const isAdd = command.startsWith('add');

    const normalizedValue: Record<SliceId, ComponentRef> = {};
    for (const [sliceId, compRef] of isAdd
      ? Object.entries(value.add as Record<string, any>)
      : Object.entries(value.remove as Record<string, any>)) {
      /* v8 ignore next -- @preserve */
      if (Array.isArray(compRef) && compRef.length > 1) {
        throw new Error(
          `LayerController insert: Component ref for slice ${sliceId} cannot be an array of size > 1. No 1:n relations supported.`,
        );
      }
      /* v8 ignore next -- @preserve */
      normalizedValue[sliceId] = Array.isArray(compRef)
        ? compRef[0]
        : (compRef as ComponentRef);
    }

    // layer to add/remove. An empty remove is left out: it would give the
    // same layer another hash.
    const row: Json = { ...(value as Json) };
    delete row['remove'];
    row['add'] = isAdd ? normalizedValue : {};
    const isEmpty = !Object.keys(normalizedValue).some(isSliceIdKey);
    if (!isAdd && !isEmpty) row['remove'] = normalizedValue;
    const layer = { ...row, ...refs } as Layer;

    // A layer that changes nothing is its base
    if (isEmpty && layer.base && (await this._hasSliceIdsOfBase(layer))) {
      return [this._insertHistoryRow(layer.base, origin)];
    }

    const rlJson = { [this._tableKey]: { _data: [layer] } } as Rljson;

    //Write component to io
    await this._core.import(rlJson);

    return [this._insertHistoryRow(hsh(layer as Json)._hash as string, origin)];
  }

  /**
   * The insert history row of an inserted layer.
   * @param ref - The ref of the layer
   * @param origin - Who inserted it
   * @returns The insert history row
   */
  private _insertHistoryRow(ref: Ref, origin?: Ref): InsertHistoryRow<any> {
    return {
      //Ref to component
      [this._tableKey + 'Ref']: ref,

      //Data from edit
      route: '',
      origin,

      //Unique id/timestamp
      timeId: timeId(),
    } as InsertHistoryRow<any>;
  }

  /**
   * Whether a layer has the slice ids row of its base.
   * @param layer - The layer, with a base
   * @returns True if so; false also when the base is not stored
   */
  private async _hasSliceIdsOfBase(layer: Layer): Promise<boolean> {
    const { [this._tableKey]: table } = await this._core.readRow(
      this._tableKey,
      layer.base as string,
    );
    const base = table._data[0] as Layer | undefined;
    return (
      base?.sliceIdsTable === layer.sliceIdsTable &&
      base.sliceIdsTableRow === layer.sliceIdsTableRow
    );
  }

  async get(where: string | Json, filter?: Json): Promise<Rljson> {
    if (typeof where === 'string') {
      return this._getByHash(where, filter);
    } else {
      return this._getByWhere(where, filter);
    }
  }

  /**
   * Resolved base layers by layer content hash. Layers are immutable,
   * so a resolved result stays valid for the controller's lifetime.
   */
  private readonly _resolvedLayers = new Map<
    string,
    { add: Record<string, string>; sliceIds: SliceId[] }
  >();

  /** Shared SliceIdControllers, one per sliceIds table */
  private readonly _sliceIdControllers = new Map<
    string,
    SliceIdController<any, any>
  >();

  private _sliceIdController(table: string): SliceIdController<any, any> {
    let controller = this._sliceIdControllers.get(table);
    if (!controller) {
      controller = new SliceIdController(this._core, table);
      this._sliceIdControllers.set(table, controller);
    }
    return controller;
  }

  /**
   * Resolves a layer along its `base` chain.
   *
   * `add` holds the assignments of the layer: those of its bases, merged
   * with `mergeLayer`. `sliceIds` holds the slice ids of the layer: its own
   * slice ids row, resolved along that row's `base` chain.
   * @param layer - The layer to resolve
   * @returns The assignments and the slice ids of the layer
   */
  async resolveBaseLayer(layer: Layer): Promise<{
    add: Record<string, string>;
    sliceIds: SliceId[];
  }> {
    const layerHash = (layer as any)._hash as string | undefined;
    if (layerHash) {
      const cached = this._resolvedLayers.get(layerHash);
      if (cached) {
        return cached;
      }
    }

    // Resolve the assignments of the base layers first
    let baseAdd: Record<string, string> = {};
    if (!!layer.base) {
      const baseLayer = await this.get(layer.base);

      /* v8 ignore next -- @preserve */
      if (!baseLayer[this._tableKey]?._data?.[0]) {
        throw new Error(`Base layer ${layer.base} does not exist.`);
      }
      /* v8 ignore next -- @preserve */
      if (baseLayer[this._tableKey]._data.length > 1) {
        throw new Error(
          `Base layer ${layer.base} resolving not possible. Not unique.`,
        );
      }

      const baseLayerData = baseLayer[this._tableKey]._data[0] as Layer;
      baseAdd = (await this.resolveBaseLayer(baseLayerData)).add;
    }

    // The slice ids of the layer are those of its own slice ids row
    const {
      [layer.sliceIdsTable]: { _data: layerSliceIds },
    } = await this._core.readRow(layer.sliceIdsTable, layer.sliceIdsTableRow);

    /* v8 ignore next -- @preserve */
    if (!layerSliceIds || layerSliceIds.length === 0) {
      throw new Error(
        `Layer sliceIds ${layer.sliceIdsTableRow} does not exist.`,
      );
    }
    /* v8 ignore next -- @preserve */
    if (layerSliceIds.length > 1) {
      throw new Error(
        `Layer sliceIds ${layer.sliceIdsTableRow} has more than one entry.`,
      );
    }

    const { add: sliceIds } = await this._sliceIdController(
      layer.sliceIdsTable,
    ).resolveBaseSliceIds(layerSliceIds[0] as SliceIds);

    const result = {
      add: mergeLayer(baseAdd, layer),
      sliceIds,
    };

    if (layerHash) {
      this._resolvedLayers.set(layerHash, result);
    }

    return result;
  }

  async getChildRefs(
    where: string | Json,
    filter?: Json,
  ): Promise<ControllerChildProperty[]> {
    const { [this._tableKey]: table } = await this.get(where, filter);
    const childRefs: ControllerChildProperty[] = [];

    for (const row of table._data) {
      childRefs.push(...(await this.getChildRefsOfRow(row as Json)));
    }

    return childRefs;
  }

  // ...........................................................................
  /**
   * Retrieves references to child entries of an already fetched row.
   * Avoids re-querying the row that the caller is already holding.
   * @param row - The layer row to collect component references from
   */
  async getChildRefsOfRow(row: Json): Promise<ControllerChildProperty[]> {
    const layer = row as Layer;
    const resolvedLayer = await this.resolveBaseLayer(layer);
    const childRefs: ControllerChildProperty[] = [];

    for (const [sliceId, ref] of Object.entries(resolvedLayer.add)) {
      childRefs.push({
        tableKey: layer.componentsTable,
        ref,
        sliceIds: [sliceId],
      });
    }

    return childRefs;
  }

  async filterRow(row: Json, _: string, value: JsonValue): Promise<boolean> {
    const layer = row as Layer;
    const compRef = value as ComponentRef;
    const resolvedLayer = await this.resolveBaseLayer(layer);

    for (const componentRef of Object.values(resolvedLayer.add)) {
      if (componentRef === compRef) {
        return true;
      }
    }

    return false;
  }
}
