// @license
// Copyright (c) 2025 Rljson
//
// Use of this source code is governed by terms that can be
import { hsh } from '@rljson/hash';
import { Json, JsonValue } from '@rljson/json';
// found in the LICENSE file in the root of this package.
import {
  InsertCommand,
  InsertHistoryRow,
  mergeSliceIds,
  Ref,
  Rljson,
  SliceId,
  SliceIds,
  SliceIdsRef,
  SliceIdsTable,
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

export interface SliceIdControllerRefs extends Partial<SliceIds> {
  base?: SliceIdsRef;
}

export class SliceIdController<N extends string, C extends SliceId[]>
  extends BaseController<SliceIdsTable, C>
  implements Controller<SliceIdsTable, C, N>
{
  constructor(
    protected readonly _core: Core,
    protected readonly _tableKey: TableKey,
    private _refs?: SliceIdControllerRefs,
  ) {
    super(_core, _tableKey);
    this._contentType = 'sliceIds';
  }

  async init() {
    // Validate Table

    // Table must be of type sliceIds
    const contentType = await this._core.contentType(this._tableKey);
    if (contentType !== 'sliceIds') {
      throw new Error(`Table ${this._tableKey} is not of type sliceIds.`);
    }

    //Get TableCfg
    this._tableCfg = await this._core.tableCfg(this._tableKey);

    // Validate refs or try to read them from the first row of the table
    if (this._refs && this._refs.base) {
      // Validate base sliceId exists
      const {
        [this._tableKey]: { _data: SliceIds },
      } = await this._core.readRow(this._tableKey, this._refs.base);

      // Base sliceId must exist
      if (SliceIds.length === 0) {
        throw new Error(`Base sliceId ${this._refs.base} does not exist.`);
      }
    }
  }

  async insert(
    command: InsertCommand,
    value: SliceId[],
    origin?: Ref,
    refs?: ControllerRefs,
  ): Promise<InsertHistoryRow<any>[]> {
    // Validate command
    if (!command.startsWith('add') && !command.startsWith('remove')) {
      throw new Error(
        `Command ${command} is not supported by SliceIdController.`,
      );
    }

    // sliceIds to add/remove. An empty remove is left out: it would give the
    // same slice ids another hash.
    const isAdd = command.startsWith('add');
    const sliceIds = {
      add: isAdd ? value : [],
      ...(!isAdd && value.length > 0 ? { remove: value } : {}),
      ...(refs || this._refs),
    } as SliceIds & { _hash?: string };

    // Slice ids that change nothing are their base
    if (value.length === 0 && sliceIds.base) {
      return [this._insertHistoryRow(sliceIds.base, origin)];
    }

    const rlJson = { [this._tableKey]: { _data: [sliceIds] } } as Rljson;

    //Write component to io
    await this._core.import(rlJson);

    return [
      this._insertHistoryRow(hsh(sliceIds as Json)._hash as string, origin),
    ];
  }

  /**
   * The insert history row of inserted slice ids.
   * @param ref - The ref of the slice ids
   * @param origin - Who inserted them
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

  async get(where: string | Json, filter?: Json): Promise<Rljson> {
    if (typeof where === 'string') {
      return this._getByHash(where, filter);
    } else {
      return this._getByWhere(where, filter);
    }
  }

  /**
   * Resolved sliceIds by content hash. SliceIds rows are immutable,
   * so a resolved result stays valid for the controller's lifetime.
   */
  private readonly _resolvedSliceIds = new Map<string, { add: SliceId[] }>();

  async resolveBaseSliceIds(sliceIds: SliceIds): Promise<{
    add: SliceId[];
  }> {
    const sliceIdsHash = (sliceIds as any)._hash as string | undefined;
    if (sliceIdsHash) {
      const cached = this._resolvedSliceIds.get(sliceIdsHash);
      if (cached) {
        return cached;
      }
    }

    let base: SliceId[] = [];

    if (!!sliceIds.base) {
      const baseSliceIds = await this.get(sliceIds.base);

      /* v8 ignore next -- @preserve */
      if (!baseSliceIds[this._tableKey]?._data?.[0]) {
        throw new Error(`Base sliceIds ${sliceIds.base} does not exist.`);
      }
      /* v8 ignore next -- @preserve */
      if (baseSliceIds[this._tableKey]._data.length > 1) {
        throw new Error(
          `Base sliceIds ${sliceIds.base} has more than one entry.`,
        );
      }

      const baseSliceId = baseSliceIds[this._tableKey]._data[0] as SliceIds;
      base = (await this.resolveBaseSliceIds(baseSliceId)).add;
    }

    // The base package defines how a row is merged with its base
    const result = { add: mergeSliceIds(base, sliceIds) };

    if (sliceIdsHash) {
      this._resolvedSliceIds.set(sliceIdsHash, result);
    }

    return result;
  }

  /* v8 ignore next -- @preserve */
  async getChildRefs(): Promise<ControllerChildProperty[]> {
    return [];
  }

  /* v8 ignore next -- @preserve */
  async getChildRefsOfRow(): Promise<ControllerChildProperty[]> {
    return [];
  }

  async filterRow(row: Json, _: string, value: JsonValue): Promise<boolean> {
    const sliceIds = row as SliceIds;
    const sliceId = value as SliceId;

    for (const sId of Object.values(sliceIds.add)) {
      if (sliceId === sId) {
        return true;
      }
    }

    return false;
  }
}
