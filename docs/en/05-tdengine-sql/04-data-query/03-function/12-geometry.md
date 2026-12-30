---
sidebar_label: Geometry Functions
title: Geometry Functions
description: Syntax and usage of geometry functions
toc_max_heading_level: 4
---

## Geometry Functions

### Geometry Input Functions

#### ST_GeomFromText

```sql
ST_GeomFromText(VARCHAR WKT expr)
```

**Function Classification**: Scalar function.

**Function Description**: Creates geometry data from a specified geometric value based on Well-Known Text (WKT) representation.

**Return Type**: GEOMETRY

**Applicable Data Types**: VARCHAR

**Applicable Table Types**: Basic tables and supertables

**Usage Instructions**: The input can be one of the WKT strings, such as POINT, LINESTRING, POLYGON, MULTIPOINT, MULTILINESTRING, MULTIPOLYGON, GEOMETRYCOLLECTION. The output is the GEOMETRY data type defined in binary string form.

### Geometry Output Functions

#### ST_AsText

```sql
ST_AsText(GEOMETRY geom)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the specified Well-Known Text (WKT) representation from geometry data.

**Return Type**: VARCHAR

**Applicable Data Types**: GEOMETRY

**Applicable Table Types**: Basic tables and supertables

**Usage Instructions**: The output can be one of the WKT strings, such as POINT, LINESTRING, POLYGON, MULTIPOINT, MULTILINESTRING, MULTIPOLYGON, GEOMETRYCOLLECTION.

### Geometry Relationship Functions

#### ST_Intersects

```sql
ST_Intersects(GEOMETRY geomA, GEOMETRY geomB)
```

**Function Classification**: Scalar function.

**Function Description**: Compares two geometry objects and returns true if they intersect.

**Return Type**: BOOL

**Applicable Data Types**: GEOMETRY, GEOMETRY

**Applicable Table Types**: Basic tables and supertables

**Usage Instructions**: If the two geometry objects share any point, they intersect.

#### ST_Equals

```sql
ST_Equals(GEOMETRY geomA, GEOMETRY geomB)
```

**Function Classification**: Scalar function.

**Function Description**: Returns TRUE if the given geometry objects are "spatially equal".

**Return Type**: BOOL

**Applicable Data Types**: GEOMETRY, GEOMETRY

**Applicable Table Types**: Basic tables and supertables

**Usage Instructions**: "Spatially equal" means that ST_Contains(A,B) = true and ST_Contains(B,A) = true, and the order of points may differ but represent the same geometric structure.

#### ST_Touches

```sql
ST_Touches(GEOMETRY geomA, GEOMETRY geomB)
```

**Function Classification**: Scalar function.

**Function Description**: Returns TRUE if A and B intersect, but their interiors do not intersect.

**Return Type**: BOOL

**Applicable Data Types**: GEOMETRY, GEOMETRY

**Applicable Table Types**: Basic tables and supertables

**Usage Instructions**: A and B have at least one common point, and these common points are located on at least one boundary. For point/point input, the relationship is always FALSE, because points have no boundaries.

#### ST_Covers

```sql
ST_Covers(GEOMETRY geomA, GEOMETRY geomB)
```

**Function Classification**: Scalar function.

**Function Description**: Returns TRUE if every point in B is inside the geometric shape A (intersecting with the interior or boundary).

**Return Type**: BOOL

**Applicable Data Types**: GEOMETRY, GEOMETRY

**Applicable Table Types**: Basic tables and supertables

**Usage Instructions**: A contains B means that no points in B are outside of A (on the outside).

#### ST_Contains

```sql
ST_Contains(GEOMETRY geomA, GEOMETRY geomB)
```

**Function Classification**: Scalar function.

**Function Description**: Returns TRUE if geometric shape A contains geometric shape B.

**Return Type**: BOOL

**Applicable Data Types**: GEOMETRY, GEOMETRY

**Applicable Table Types**: Basic tables and supertables

**Usage Instructions**: A contains B if and only if all points of B are inside A (i.e., located inside or on the boundary) (or equivalently, no points of B are outside A), and the interiors of A and B have at least one point in common.

#### ST_ContainsProperly

```sql
ST_ContainsProperly(GEOMETRY geomA, GEOMETRY geomB)
```

**Function Classification**: Scalar function.

**Function Description**: Returns TRUE if every point of B is inside A.

**Return Type**: BOOL

**Applicable Data Types**: GEOMETRY, GEOMETRY

**Applicable Table Types**: Basic tables and supertables

**Usage Instructions**: No points of B are on the boundary or outside of A.
